#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <unistd.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include "common.h"
#include "download.h"

#define IO_TIMEOUT_SEC 5
#define MAX_THREADS    32

/* ---------- data ---------- */

typedef struct {
    char ip[64];
    int  port;
    long start, end;   /* bytes the peer holds: [start, end)  (end == filesize for a full copy) */
    long ts;           /* timestamp from the tracker file */
    int  dead;         /* set when we can't connect at all */
} peer_t;

typedef struct {
    char   filename[256];
    long   filesize;
    char   md5[64];
    peer_t peers[MAX_PEERS];
    int    npeers;
} track_t;

typedef struct {
    track_t track;
    char    outpath[600];
    int     fd;
    char    segpath[700];    /* progress file: one byte per segment, '1' = done */
    int     segfd;
    long    nseg;
    char   *seg_done;
    long    next_seg;
    int     failed;
    pthread_mutex_t mu;      /* protects next_seg, seg_done, failed, peer.dead */
    pthread_mutex_t upd_mu;  /* serialises updatetracker messages */
    long    last_reported;
    const char *my_ip;
    int     my_port;
    const char *tracker_ip;
    int     tracker_port;
} dl_t;

typedef struct { dl_t *d; int id; } worker_arg_t;

const char *dl_name = "peer";
int dl_chunk_delay_ms = 0;

/* ---------- small helpers ---------- */

static void dl_rstrip(char *s)
{
    size_t n = strlen(s);
    while (n > 0 && (s[n-1] == '\n' || s[n-1] == '\r' || s[n-1] == ' '))
        s[--n] = '\0';
}

static char *dl_after_colon(char *line)
{
    char *p = strchr(line, ':');
    if (!p) return NULL;
    p++;
    while (*p == ' ') p++;
    return p;
}

static int dl_pwrite_all(int fd, const char *buf, size_t n, off_t off)
{
    while (n > 0) {
        ssize_t w = pwrite(fd, buf, n, off);
        if (w < 0) { if (errno == EINTR) continue; return -1; }
        buf += w; n -= (size_t)w; off += w;
    }
    return 0;
}

static int dl_send_all(int fd, const char *buf, size_t n)
{
    while (n > 0) {
        ssize_t w = send(fd, buf, n, MSG_NOSIGNAL);
        if (w < 0) { if (errno == EINTR) continue; return -1; }
        buf += w; n -= (size_t)w;
    }
    return 0;
}

/* TCP connect with send/receive timeouts so a dead peer can't hang a thread. */
static int dl_connect(const char *ip, int port)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    struct timeval tv = { IO_TIMEOUT_SEC, 0 };
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);  /* also bounds connect() on Linux */

    struct sockaddr_in a;
    memset(&a, 0, sizeof a);
    a.sin_family = AF_INET;
    a.sin_port   = htons((uint16_t)port);
    if (inet_pton(AF_INET, ip, &a.sin_addr) != 1 ||
        connect(fd, (struct sockaddr *)&a, sizeof a) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

/* ---------- tracker file parsing ---------- */

static int dl_parse_track(const char *path, track_t *t)
{
    FILE *f = fopen(path, "r");
    if (!f) { perror("open tracker file"); return -1; }
    memset(t, 0, sizeof *t);

    char line[1024];
    int got_name = 0, got_size = 0, got_md5 = 0;
    while (fgets(line, sizeof line, f)) {
        dl_rstrip(line);
        if (line[0] == '\0' || line[0] == '#' || line[0] == '<') continue;

        char *v;
        if (strncmp(line, "Filename:", 9) == 0 && (v = dl_after_colon(line))) {
            snprintf(t->filename, sizeof t->filename, "%s", v); got_name = 1;
        } else if (strncmp(line, "Filesize:", 9) == 0 && (v = dl_after_colon(line))) {
            t->filesize = atol(v); got_size = 1;
        } else if (strncmp(line, "MD5:", 4) == 0 && (v = dl_after_colon(line))) {
            snprintf(t->md5, sizeof t->md5, "%s", v); got_md5 = 1;
        } else if (strncmp(line, "Description:", 12) == 0) {
            /* not needed for downloading */
        } else if (t->npeers < MAX_PEERS) {
            peer_t *p = &t->peers[t->npeers];
            if (sscanf(line, "%63[^:]:%d:%ld:%ld:%ld",
                       p->ip, &p->port, &p->start, &p->end, &p->ts) == 5)
                t->npeers++;
        }
    }
    fclose(f);

    if (!got_name || !got_size || !got_md5 || t->filesize <= 0 || t->npeers == 0) {
        printf("%s %s: tracker file %s is malformed or lists no peers\n", ts_now(), dl_name, path);
        return -1;
    }
    if (strchr(t->filename, '/') || strstr(t->filename, "..")) {
        printf("%s %s: refusing unsafe filename in tracker file\n", ts_now(), dl_name);
        return -1;
    }
    return 0;
}

/* ---------- peer selection ---------- */

/* Peer selection (spec: newest timestamp first). Among the peers that cover [s,e),
 * aren't us, aren't dead and haven't already failed for this segment, thread k takes
 * the k-th newest (wrapping around), so the threads pull from different peers at once
 * while the newest peer is always used first. Returns index or -1. */
static int dl_pick_peer(dl_t *d, int tid, long s, long e, const char *tried)
{
    int cand[MAX_PEERS], n = 0;
    pthread_mutex_lock(&d->mu);
    for (int i = 0; i < d->track.npeers; i++) {
        peer_t *p = &d->track.peers[i];
        if (p->dead || tried[i]) continue;
        if (p->port == d->my_port && strcmp(p->ip, d->my_ip) == 0) continue;
        if (p->start > s || p->end < e) continue;
        int j = n++;                              /* insertion sort, newest first */
        while (j > 0 && d->track.peers[cand[j - 1]].ts < p->ts) { cand[j] = cand[j - 1]; j--; }
        cand[j] = i;
    }
    pthread_mutex_unlock(&d->mu);
    return n == 0 ? -1 : cand[(tid - 1) % n];
}

/* ---------- chunk + segment download ---------- */

/* Peer-to-peer protocol (matches handle_peer in peer.c):
 *   request: <GET filename start end>\n     (end is exclusive, end-start <= 1024)
 *   reply:   <GET succ N>\n  followed by N raw bytes
 *            or <GET invalid>\n / <GET fail>\n
 * Several requests may be sent one after another on the same connection.
 * Returns 0 ok, -1 on any failure. */
static int dl_fetch_chunk(int fd, const char *name, long off, int len, char *buf)
{
    char req[512];
    snprintf(req, sizeof req, "<GET %s %ld %ld>\n", name, off, off + len);
    if (dl_send_all(fd, req, strlen(req)) < 0) return -1;

    /* Read the header line one byte at a time so no data bytes are consumed. */
    char hdr[64];
    int hn = 0;
    while (hn < (int)sizeof hdr - 1) {
        char c;
        ssize_t n = recv(fd, &c, 1, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return -1;
        if (c == '\n') break;
        hdr[hn++] = c;
    }
    hdr[hn] = '\0';

    int count = -1;
    if (sscanf(hdr, "<GET succ %d>", &count) != 1 || count != len)
        return -1;                         /* <GET invalid>, <GET fail>, or wrong size */

    int got = 0;
    while (got < len) {
        ssize_t n = recv(fd, buf + got, (size_t)(len - got), 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) break;
        got += (int)n;
    }
    return (got == len) ? 0 : -1;
}

static void dl_mark_dead(dl_t *d, peer_t *p)
{
    pthread_mutex_lock(&d->mu);
    p->dead = 1;
    pthread_mutex_unlock(&d->mu);
}

/* Download one segment, switching peers if the current one fails. */
static int fetch_segment(dl_t *d, int tid, long seg)
{
    long s = seg * DL_SEGMENT_SIZE;
    long e = s + DL_SEGMENT_SIZE;
    if (e > d->track.filesize) e = d->track.filesize;

    char tried[MAX_PEERS];
    memset(tried, 0, sizeof tried);
    char buf[DL_CHUNK_SIZE];
    long pos = s;

    while (pos < e) {
        int pi = dl_pick_peer(d, tid, s, e, tried);
        if (pi < 0) return -1;                 /* no peer left for this segment */
        peer_t *p = &d->track.peers[pi];
        tried[pi] = 1;                         /* don't come back to it for this segment */

        int fd = dl_connect(p->ip, p->port);
        if (fd < 0) {                          /* stale tracker entry: skip it for everyone */
            printf("%s %s: cannot connect to %s %d, trying another peer\n",
                   ts_now(), dl_name, p->ip, p->port);
            dl_mark_dead(d, p);
            continue;
        }
        printf("%s %s downloading %ld to %ld bytes of %s from %s %d\n",
               ts_now(), dl_name, pos, e, d->track.filename, p->ip, p->port);

        while (pos < e) {
            int len = (e - pos < DL_CHUNK_SIZE) ? (int)(e - pos) : DL_CHUNK_SIZE;
            if (dl_fetch_chunk(fd, d->track.filename, pos, len, buf) != 0) {
                printf("%s %s: %s %d stopped sending at byte %ld, trying another peer\n",
                       ts_now(), dl_name, p->ip, p->port, pos);
                break;                         /* pick another peer, continue from `pos` */
            }
            if (dl_pwrite_all(d->fd, buf, (size_t)len, pos) < 0) {
                perror("pwrite");
                close(fd);
                return -1;
            }
            pos += len;
            if (dl_chunk_delay_ms > 0) usleep((useconds_t)dl_chunk_delay_ms * 1000);
        }
        close(fd);
    }
    return 0;
}

/* ---------- updatetracker ---------- */

static void dl_send_update(dl_t *d, long end)
{
    pthread_mutex_lock(&d->upd_mu);
    if (end > d->last_reported) {
        int fd = dl_connect(d->tracker_ip, d->tracker_port);
        if (fd >= 0) {
            char msg[512], reply[256];
            snprintf(msg, sizeof msg, "<updatetracker %s 0 %ld %s %d>\n",
                     d->track.filename, end, d->my_ip, d->my_port);
            if (dl_send_all(fd, msg, strlen(msg)) == 0) {
                ssize_t n = recv(fd, reply, sizeof reply - 1, 0);
                if (n > 0) {
                    reply[n] = '\0';
                    dl_rstrip(reply);
                    printf("%s %s: updatetracker %s 0 %ld %s %d -> %s\n", ts_now(), dl_name,
                           d->track.filename, end, d->my_ip, d->my_port, reply);
                    if (strstr(reply, "succ")) d->last_reported = end;
                }
            }
            close(fd);
        } else {
            printf("%s %s: updatetracker: cannot reach tracker\n", ts_now(), dl_name);
        }
    }
    pthread_mutex_unlock(&d->upd_mu);
}

/* End of the contiguous run of finished segments starting at byte 0. Caller holds d->mu. */
static long dl_prefix_end(dl_t *d)
{
    long k = 0;
    while (k < d->nseg && d->seg_done[k]) k++;
    long end = k * DL_SEGMENT_SIZE;
    return end > d->track.filesize ? d->track.filesize : end;
}

static void dl_segment_done(dl_t *d, long seg)
{
    pthread_mutex_lock(&d->mu);
    d->seg_done[seg] = 1;
    if (pwrite(d->segfd, "1", 1, seg) != 1)          /* remember it in case we crash */
        perror("write progress file");
    long end = dl_prefix_end(d);
    pthread_mutex_unlock(&d->mu);

    if (end > 0) dl_send_update(d, end);
}

/* ---------- download_worker + driver ---------- */

static void *download_worker(void *arg)
{
    worker_arg_t *w = arg;
    dl_t *d = w->d;
    for (;;) {
        pthread_mutex_lock(&d->mu);
        while (d->next_seg < d->nseg && d->seg_done[d->next_seg]) d->next_seg++;  /* resumed */
        if (d->failed || d->next_seg >= d->nseg) { pthread_mutex_unlock(&d->mu); break; }
        long seg = d->next_seg++;                    /* mutually exclusive segment */
        pthread_mutex_unlock(&d->mu);

        if (fetch_segment(d, w->id, seg) != 0) {
            printf("%s %s: no reachable peer has bytes %ld to %ld of %s\n", ts_now(), dl_name,
                   seg * DL_SEGMENT_SIZE, (seg + 1) * DL_SEGMENT_SIZE, d->track.filename);
            pthread_mutex_lock(&d->mu);
            d->failed = 1;
            pthread_mutex_unlock(&d->mu);
            break;
        }
        dl_segment_done(d, seg);
    }
    return NULL;
}

int download_file(const char *track_path, const char *save_dir,
                  const char *my_ip, int my_port,
                  const char *tracker_ip, int tracker_port, int nthreads)
{
    dl_t d;
    memset(&d, 0, sizeof d);
    d.my_ip = my_ip; d.my_port = my_port;
    d.tracker_ip = tracker_ip; d.tracker_port = tracker_port;

    if (dl_parse_track(track_path, &d.track) != 0) return -1;

    /* Open (or reopen, when resuming) the output file in the shared folder */
    snprintf(d.outpath, sizeof d.outpath, "%s/%s", save_dir, d.track.filename);
    struct stat st;
    int had_file = (stat(d.outpath, &st) == 0 && st.st_size == d.track.filesize);
    d.fd = open(d.outpath, O_CREAT | O_RDWR, 0644);
    if (d.fd < 0) { perror("open output file"); return -1; }
    if (ftruncate(d.fd, d.track.filesize) < 0) { perror("ftruncate"); close(d.fd); return -1; }

    d.nseg = (d.track.filesize + DL_SEGMENT_SIZE - 1) / DL_SEGMENT_SIZE;
    d.seg_done = calloc((size_t)d.nseg, 1);
    if (!d.seg_done) { close(d.fd); return -1; }

    /* Progress file: reuse it only if it matches this file and the data is still there */
    snprintf(d.segpath, sizeof d.segpath, "%s.seg", track_path);
    d.segfd = open(d.segpath, O_CREAT | O_RDWR, 0644);
    if (d.segfd < 0) { perror("open progress file"); free(d.seg_done); close(d.fd); return -1; }
    long resumed = 0;
    if (had_file && fstat(d.segfd, &st) == 0 && st.st_size == d.nseg) {
        char *bits = malloc((size_t)d.nseg);
        if (bits && pread(d.segfd, bits, (size_t)d.nseg, 0) == d.nseg)
            for (long i = 0; i < d.nseg; i++)
                if (bits[i] == '1') { d.seg_done[i] = 1; resumed++; }
        free(bits);
    }
    if (resumed == 0) {                               /* fresh start: all segments missing */
        char *zeros = calloc((size_t)d.nseg, 1);
        if (!zeros || ftruncate(d.segfd, 0) < 0 || pwrite(d.segfd, zeros, (size_t)d.nseg, 0) != d.nseg) {
            perror("init progress file");
            free(zeros); free(d.seg_done); close(d.fd); close(d.segfd);
            return -1;
        }
        free(zeros);
    }

    pthread_mutex_init(&d.mu, NULL);
    pthread_mutex_init(&d.upd_mu, NULL);

    long remaining = d.nseg - resumed;
    if (nthreads <= 0) nthreads = DL_DEFAULT_THREADS;
    if (nthreads > MAX_THREADS) nthreads = MAX_THREADS;
    if (nthreads > remaining) nthreads = (int)remaining;

    if (resumed > 0) {
        printf("%s %s: resuming %s, %ld of %ld segments already downloaded\n",
               ts_now(), dl_name, d.track.filename, resumed, d.nseg);
        long end = dl_prefix_end(&d);                 /* tell the tracker what we already hold */
        if (end > 0) dl_send_update(&d, end);
    }
    printf("%s %s: downloading %s (%ld bytes, %ld segments of %d bytes) with %d threads\n",
           ts_now(), dl_name, d.track.filename, d.track.filesize, d.nseg, DL_SEGMENT_SIZE, nthreads);

    pthread_t    tid[MAX_THREADS];
    worker_arg_t wa[MAX_THREADS];
    int started = 0;
    for (int i = 0; i < nthreads; i++) {
        wa[i].d = &d; wa[i].id = i + 1;
        if (pthread_create(&tid[i], NULL, download_worker, &wa[i]) != 0) {
            perror("pthread_create");
            pthread_mutex_lock(&d.mu); d.failed = 1; pthread_mutex_unlock(&d.mu);
            break;
        }
        started++;
    }
    for (int i = 0; i < started; i++) pthread_join(tid[i], NULL);

    int ok = !d.failed;
    for (long i = 0; ok && i < d.nseg; i++) if (!d.seg_done[i]) ok = 0;
    close(d.fd);
    close(d.segfd);

    if (ok) {
        char got[33];
        if (stat(d.outpath, &st) != 0 || st.st_size != d.track.filesize) {
            printf("%s %s: %s has the wrong size after download\n", ts_now(), dl_name, d.track.filename);
            ok = 0;
        } else if (dl_compute_md5(d.outpath, got) != 0) {
            printf("%s %s: could not compute MD5 of %s\n", ts_now(), dl_name, d.track.filename);
            ok = 0;
        } else if (strcasecmp(got, d.track.md5) != 0) {
            printf("%s %s: MD5 MISMATCH for %s: expected %s, got %s - starting over\n",
                   ts_now(), dl_name, d.track.filename, d.track.md5, got);
            remove(d.segpath);         /* data is bad: next attempt downloads everything again */
            ok = 0;
        } else {
            printf("%s %s: File %s download complete, MD5 verified (%s)\n",
                   ts_now(), dl_name, d.track.filename, got);
            remove(track_path);        /* done: drop the cached tracker file */
            remove(d.segpath);
        }
    }

    free(d.seg_done);
    pthread_mutex_destroy(&d.mu);
    pthread_mutex_destroy(&d.upd_mu);
    return ok ? 0 : -1;
}
