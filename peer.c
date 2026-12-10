/*
 * peer.c - P2P peer program.
 *
 * Usage (run inside a peer folder, e.g. peer3/):
 *   ./peer                          interactive: type REQ LIST, GET x.track, createtracker,
 *                                   updatetracker, share <file> <description>, help, quit
 *   ./peer seed <file> [description] [-d ms]
 *                                   seed: send createtracker for shared/<file>, then keep serving
 *   ./peer auto [-d ms]             downloader: REQ LIST, then GET + download every listed file,
 *                                   then keep serving
 *   -d ms                           pause after each 1024-byte chunk (slows downloads for the demo)
 *
 * Every mode runs a server thread (serves file chunks to other peers) and an updater
 * thread (periodic updatetracker). On start-up any incomplete download found in cache/
 * is resumed. SIGINT/SIGTERM print "<Peer> terminated" and exit.
 */
#include "common.h"
#include "download.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <ctype.h>
#include <unistd.h>
#include <libgen.h>
#include <dirent.h>
#include <pthread.h>
#include <signal.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <netinet/in.h>
#include <arpa/inet.h>

#define CLIENT_CFG    "clientThreadConfig.cfg"
#define SERVER_CFG    "serverThreadConfig.cfg"
#define CACHE_DIR     "cache"     /* downloaded .track files */
#define MAX_ATTEMPTS  20          /* tries per file before an automatic download gives up */
#define MAX_LISTED    64          /* most files handled from one REQ LIST reply */

/* Set by read_configs() */
int  tracker_port;
char tracker_ip[64];
int  update_interval = 900;     /* seconds */
int  my_port;
char shared_dir[256];
char my_ip[64];                 /* detected, not configured */
char peer_name[64];             /* folder name, capitalised: "peer1" -> "Peer1" */
static char term_msg[96];       /* prepared before signals can arrive */

/* ---------------------------------------------------------------- config */

/* Copy the last non-empty line of a config file into out. Returns 0 or -1. */
static int config_last_line(const char *path, char *out, int max)
{
    char line[MAXLINE];
    int found = -1;
    for (int n = 1; config_line(path, n, line, sizeof line) == 0; n++) {
        if (line[0] != '\0') {
            snprintf(out, (size_t)max, "%s", line);
            found = 0;
        }
    }
    return found;
}

/* Read both config files; exit on error. */
static void read_configs(void)
{
    char line[MAXLINE];

    /* client cfg: tracker port, tracker IP, update interval (last line) */
    if (config_line(CLIENT_CFG, 1, line, sizeof line) != 0) {
        fprintf(stderr, "Error: cannot read %s\n", CLIENT_CFG);
        exit(1);
    }
    tracker_port = atoi(line);
    if (config_line(CLIENT_CFG, 2, tracker_ip, sizeof tracker_ip) != 0 ||
        config_last_line(CLIENT_CFG, line, sizeof line) != 0) {
        fprintf(stderr, "Error: %s needs 3 lines (tracker port, tracker IP, update interval)\n",
                CLIENT_CFG);
        exit(1);
    }
    update_interval = atoi(line);

    /* server cfg: listen port, shared folder (last line) */
    if (config_line(SERVER_CFG, 1, line, sizeof line) != 0 ||
        config_last_line(SERVER_CFG, shared_dir, sizeof shared_dir) != 0) {
        fprintf(stderr, "Error: %s needs 2 lines (listen port, shared folder)\n", SERVER_CFG);
        exit(1);
    }
    my_port = atoi(line);

    if (tracker_port <= 0 || my_port <= 0 || update_interval <= 0) {
        fprintf(stderr, "Error: ports and update interval must be positive numbers\n");
        exit(1);
    }
}

/* Get the local IP by connecting a UDP socket toward the tracker (nothing is sent). */
static void find_my_ip(void)
{
    strcpy(my_ip, "127.0.0.1");                 /* fallback */
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) return;

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof addr);
    addr.sin_family = AF_INET;
    addr.sin_port   = htons((uint16_t)tracker_port);
    if (inet_pton(AF_INET, tracker_ip, &addr.sin_addr) == 1 &&
        connect(fd, (struct sockaddr *)&addr, sizeof addr) == 0) {
        struct sockaddr_in local;
        socklen_t len = sizeof local;
        if (getsockname(fd, (struct sockaddr *)&local, &len) == 0)
            inet_ntop(AF_INET, &local.sin_addr, my_ip, sizeof my_ip);
    }
    close(fd);
}

/* ---------------------------------------------------------------- tracker requests */

/* Send "<cmd>\n" to the tracker and return its full reply (caller frees), or NULL. */
static char *tracker_request(const char *cmd)
{
    int fd = connect_to(tracker_ip, tracker_port);
    if (fd < 0) {
        printf("%s %s: cannot connect to tracker %s:%d\n",
               ts_now(), peer_name, tracker_ip, tracker_port);
        return NULL;
    }

    char msg[MAXLINE + 4];
    snprintf(msg, sizeof msg, "<%s>\n", cmd);
    if (send_str(fd, msg) < 0) {
        printf("%s %s: failed to send request to tracker\n", ts_now(), peer_name);
        close(fd);
        return NULL;
    }

    /* Tracker closes the connection when done; grow the buffer as needed */
    size_t cap = 4096, len = 0;
    char *reply = malloc(cap);
    if (!reply) { close(fd); return NULL; }
    ssize_t n;
    while ((n = read(fd, reply + len, cap - len - 1)) > 0) {
        len += (size_t)n;
        if (len + 1 >= cap) {
            char *bigger = realloc(reply, cap * 2);
            if (!bigger) { free(reply); close(fd); return NULL; }
            reply = bigger;
            cap *= 2;
        }
    }
    reply[len] = '\0';
    close(fd);
    return reply;
}

/* Print each line of a tracker reply with this peer's name in front. */
static void print_reply(const char *reply)
{
    const char *p = reply;
    while (*p) {
        const char *nl = strchr(p, '\n');
        int len = nl ? (int)(nl - p) : (int)strlen(p);
        if (len > 0) printf("%s %s: %.*s\n", ts_now(), peer_name, len, p);
        if (!nl) break;
        p = nl + 1;
    }
}

/* GET <track_name> from the tracker, check its MD5 and save it to cache/.
 * The saved path is written to out_path. Returns 0 on success, -1 on failure. */
static int get_tracker_file(const char *track_name, char *out_path, size_t out_max)
{
    char cmd[512];
    snprintf(cmd, sizeof cmd, "GET %s", track_name);
    printf("%s %s: %s\n", ts_now(), peer_name, cmd);

    char *reply = tracker_request(cmd);
    if (!reply) return -1;

    const char *begin_tag = "<REP GET BEGIN>\n";
    const char *begin = strstr(reply, begin_tag);
    const char *end   = begin ? strstr(begin, "<REP GET END") : NULL;
    if (!begin || !end) {
        printf("%s %s: GET %s failed (tracker has no such file)\n", ts_now(), peer_name, track_name);
        free(reply);
        return -1;
    }
    const char *content = begin + strlen(begin_tag);
    size_t content_len  = (size_t)(end - content);

    char expected_md5[33] = "", actual_md5[33];
    sscanf(end, "<REP GET END %32[0-9a-fA-F]", expected_md5);
    md5_buf((const unsigned char *)content, content_len, actual_md5);

    if (strcasecmp(actual_md5, expected_md5) != 0) {
        printf("%s %s: MD5 mismatch for %s (expected %s, got %s) - discarding\n",
               ts_now(), peer_name, track_name, expected_md5, actual_md5);
        free(reply);
        return -1;
    }

    snprintf(out_path, out_max, "%s/%s", CACHE_DIR, track_name);
    FILE *f = fopen(out_path, "wb");
    if (!f) {
        printf("%s %s: cannot write %s\n", ts_now(), peer_name, out_path);
        free(reply);
        return -1;
    }
    fwrite(content, 1, content_len, f);
    fclose(f);
    printf("%s %s: <REP GET END %s> tracker file %s received, MD5 OK, saved to %s\n",
           ts_now(), peer_name, expected_md5, track_name, out_path);
    free(reply);
    return 0;
}

/* Required by download.c */
int dl_compute_md5(const char *path, char out_hex[33])
{
    return md5_file(path, out_hex);
}

/* Get the latest tracker file for <fname> and download (or resume) it.
 * With retry, an incomplete download is tried again every update_interval seconds
 * with a fresh tracker file, as the spec asks. Returns 0 when the file is complete. */
static int fetch_and_download(const char *fname, int retry)
{
    char track[300], path[512];
    snprintf(track, sizeof track, "%s.track", fname);

    for (int attempt = 1; ; attempt++) {
        if (get_tracker_file(track, path, sizeof path) == 0 &&
            download_file(path, shared_dir, my_ip, my_port,
                          tracker_ip, tracker_port, DL_DEFAULT_THREADS) == 0)
            return 0;
        if (!retry || attempt >= MAX_ATTEMPTS) {
            printf("%s %s: download of %s FAILED\n", ts_now(), peer_name, fname);
            return -1;
        }
        printf("%s %s: %s is incomplete, asking the tracker again in %d s (attempt %d of %d)\n",
               ts_now(), peer_name, fname, update_interval, attempt + 1, MAX_ATTEMPTS);
        sleep((unsigned)update_interval);
    }
}

/* Thread wrapper: arg is a malloc'd file name. */
static void *download_thread(void *arg)
{
    char *fname = arg;
    fetch_and_download(fname, 1);
    free(fname);
    return NULL;
}

/* Start a detached download thread per file name; returns the joinable ids in tids. */
static int start_download(const char *fname, pthread_t *tid)
{
    char *copy = strdup(fname);
    if (!copy) return -1;
    if (pthread_create(tid, NULL, download_thread, copy) != 0) {
        printf("%s %s: cannot start download thread for %s\n", ts_now(), peer_name, fname);
        free(copy);
        return -1;
    }
    return 0;
}

/* Spec: on start-up, look in cache/ for incomplete downloads and finish them
 * (the progress file means only the missing bytes are fetched). */
static void resume_incomplete(void)
{
    DIR *d = opendir(CACHE_DIR);
    if (!d) return;
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        size_t len = strlen(e->d_name);
        if (e->d_name[0] == '.' || len <= 6 || strcmp(e->d_name + len - 6, ".track") != 0)
            continue;
        char fname[256];
        snprintf(fname, sizeof fname, "%.*s", (int)(len - 6), e->d_name);
        printf("%s %s: found incomplete download of %s in %s/, resuming\n",
               ts_now(), peer_name, fname, CACHE_DIR);
        pthread_t t;
        if (start_download(fname, &t) == 0) pthread_detach(t);
    }
    closedir(d);
}

/* share <filename> <description>: build and send createtracker for a shared file.
 * Returns 0 if the tracker answered succ or ferr (tracker file exists), else -1. */
static int share_file(const char *args)
{
    char fname[256], desc[512] = "";
    if (sscanf(args, "%255s %511[^\n]", fname, desc) < 1) {
        printf("Usage: share <filename> <description>\n");
        return -1;
    }
    if (desc[0] == '\0') strcpy(desc, "no_description");
    for (char *p = desc; *p; p++) if (*p == ' ') *p = '_';   /* spec uses _ for spaces */

    char path[512];
    snprintf(path, sizeof path, "%s/%s", shared_dir, fname);
    struct stat st;
    if (stat(path, &st) != 0) {
        printf("%s %s: %s not found in shared folder\n", ts_now(), peer_name, fname);
        return -1;
    }
    char md5[33];
    if (md5_file(path, md5) != 0) {
        printf("%s %s: could not compute MD5 of %s\n", ts_now(), peer_name, fname);
        return -1;
    }

    char cmd[MAXLINE];
    snprintf(cmd, sizeof cmd, "createtracker %s %lld %s %s %s %d",
             fname, (long long)st.st_size, desc, md5, my_ip, my_port);
    printf("%s %s: %s\n", ts_now(), peer_name, cmd);

    char *reply = tracker_request(cmd);
    if (!reply) return -1;
    print_reply(reply);
    int ok = strstr(reply, "succ") || strstr(reply, "ferr");
    free(reply);
    return ok ? 0 : -1;
}

/* ---------------------------------------------------------------- automatic downloader */

/* REQ LIST, then GET and download every listed file in parallel (one thread per file). */
static void run_auto(void)
{
    printf("%s %s: REQ LIST\n", ts_now(), peer_name);
    char *reply = tracker_request("REQ LIST");
    if (!reply) return;
    print_reply(reply);

    /* Lines look like <1 name size md5> */
    char names[MAX_LISTED][256], md5s[MAX_LISTED][33];
    int count = 0;
    for (char *line = strtok(reply, "\n"); line && count < MAX_LISTED; line = strtok(NULL, "\n")) {
        int idx;
        long size;
        if (sscanf(line, "<%d %255s %ld %32[0-9a-fA-F]>", &idx, names[count], &size, md5s[count]) == 4)
            count++;
    }
    free(reply);
    if (count == 0) {
        printf("%s %s: tracker lists no files\n", ts_now(), peer_name);
        return;
    }

    pthread_t tids[MAX_LISTED];
    int started[MAX_LISTED] = {0};
    for (int i = 0; i < count; i++) {
        /* Skip files we already have in full (no incomplete download in cache/) */
        char path[600], cached[600], md5[33];
        snprintf(path, sizeof path, "%s/%s", shared_dir, names[i]);
        snprintf(cached, sizeof cached, "%s/%s.track", CACHE_DIR, names[i]);
        if (access(cached, F_OK) != 0 && md5_file(path, md5) == 0 && strcasecmp(md5, md5s[i]) == 0) {
            printf("%s %s: already have %s, not downloading\n", ts_now(), peer_name, names[i]);
            continue;
        }
        started[i] = (start_download(names[i], &tids[i]) == 0);
    }
    for (int i = 0; i < count; i++)
        if (started[i]) pthread_join(tids[i], NULL);
    printf("%s %s: finished downloading, now sharing\n", ts_now(), peer_name);
}

/* ---------------------------------------------------------------- server side */

/* Serve chunk requests on one connection: <GET file start end> (end exclusive,
 * at most CHUNK_SIZE bytes), any number of them, until the other side closes.
 * Replies <GET succ N> + N bytes, <GET invalid> (too large), or <GET fail>. */
static void *handle_peer(void *arg)
{
    int fd = *(int *)arg;
    free(arg);

    char req[MAXLINE], fname[256];
    long long start, end;
    while (read_line(fd, req, sizeof req) > 0) {
        strip_message(req);
        if (sscanf(req, "GET %255s %lld %lld", fname, &start, &end) != 3) {
            send_str(fd, "<GET fail>\n");
            break;
        }

        long long want = end - start;
        if (start < 0 || want <= 0 || want > CHUNK_SIZE) {
            send_str(fd, "<GET invalid>\n");
            printf("%s %s: rejected request for %lld bytes of %s (limit %d)\n",
                   ts_now(), peer_name, want, fname, CHUNK_SIZE);
            break;
        }
        if (strchr(fname, '/') || strstr(fname, "..")) {    /* stay inside shared folder */
            send_str(fd, "<GET fail>\n");
            break;
        }

        char path[512], data[CHUNK_SIZE];
        snprintf(path, sizeof path, "%s/%s", shared_dir, fname);
        FILE *f = fopen(path, "rb");
        size_t got = 0;
        if (f && fseek(f, start, SEEK_SET) == 0)
            got = fread(data, 1, (size_t)want, f);
        if (f) fclose(f);

        if (got == 0) {
            send_str(fd, "<GET fail>\n");
            break;
        }
        char header[64];
        snprintf(header, sizeof header, "<GET succ %zu>\n", got);
        if (send_str(fd, header) < 0 || write_all(fd, data, got) < 0) break;
    }
    close(fd);
    return NULL;
}

/* Accept peer connections forever; one thread per connection. */
static void *server_thread(void *arg)
{
    (void)arg;
    int lfd = listen_on(my_port);
    if (lfd < 0) {
        fprintf(stderr, "%s: cannot listen on port %d\n", peer_name, my_port);
        exit(1);
    }
    while (1) {
        int *cfd = malloc(sizeof(int));
        if (!cfd) continue;
        *cfd = accept(lfd, NULL, NULL);
        if (*cfd < 0) { free(cfd); continue; }

        pthread_t t;
        if (pthread_create(&t, NULL, handle_peer, cfd) != 0) {
            close(*cfd);
            free(cfd);
            continue;
        }
        pthread_detach(t);
    }
    return NULL;
}

/* Periodic updatetracker (spec: every n seconds, n = last line of clientThreadConfig.cfg).
 * For each complete file in the shared folder, tell the tracker this peer still has
 * bytes 0..filesize. Files still downloading (their tracker file is still in cache/)
 * are skipped: the download code reports their progress after each segment. */
static void *updater_thread(void *arg)
{
    (void)arg;
    while (1) {
        sleep((unsigned)update_interval);

        DIR *d = opendir(shared_dir);
        if (!d) continue;
        struct dirent *e;
        while ((e = readdir(d)) != NULL) {
            if (e->d_name[0] == '.') continue;              /* skip . .. and hidden files */

            char path[512], cached[512];
            struct stat st;
            snprintf(path, sizeof path, "%s/%s", shared_dir, e->d_name);
            if (stat(path, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size == 0) continue;

            snprintf(cached, sizeof cached, "%s/%s.track", CACHE_DIR, e->d_name);
            if (access(cached, F_OK) == 0) continue;        /* still downloading */

            char cmd[MAXLINE];
            snprintf(cmd, sizeof cmd, "updatetracker %s 0 %lld %s %d",
                     e->d_name, (long long)st.st_size, my_ip, my_port);
            char *reply = tracker_request(cmd);
            if (reply) {
                reply[strcspn(reply, "\n")] = '\0';
                printf("%s %s: periodic %s -> %s\n", ts_now(), peer_name, cmd, reply);
                free(reply);
            }
        }
        closedir(d);
    }
    return NULL;
}

/* ---------------------------------------------------------------- main */

static void on_terminate(int sig)
{
    (void)sig;
    ssize_t r = write(STDOUT_FILENO, term_msg, strlen(term_msg));   /* async-signal-safe */
    (void)r;
    _exit(0);
}

static void print_help(void)
{
    printf("Commands:\n"
           "  REQ LIST\n"
           "  GET filename.track\n"
           "  createtracker filename filesize description md5 ip-address port-number\n"
           "  updatetracker filename start_byte end_byte ip-address port-number\n"
           "  share <filename> <description>   (builds createtracker for you)\n"
           "  help | quit\n");
}

static void usage(const char *prog)
{
    fprintf(stderr, "Usage: %s                          (interactive)\n"
                    "       %s seed <file> [description] [-d ms]\n"
                    "       %s auto [-d ms]\n", prog, prog, prog);
    exit(1);
}

int main(int argc, char *argv[])
{
    setvbuf(stdout, NULL, _IOLBF, 0);    /* line-buffered output */
    signal(SIGPIPE, SIG_IGN);            /* a peer closing early must not kill us */

    /* Peer name = current folder name, capitalised (peer1 -> Peer1) */
    char cwd[512];
    if (getcwd(cwd, sizeof cwd))
        snprintf(peer_name, sizeof peer_name, "%s", basename(cwd));
    else
        strcpy(peer_name, "peer");
    peer_name[0] = (char)toupper((unsigned char)peer_name[0]);
    dl_name = peer_name;
    snprintf(term_msg, sizeof term_msg, "%s terminated\n", peer_name);
    signal(SIGINT, on_terminate);
    signal(SIGTERM, on_terminate);

    /* Arguments: mode, seed file + description, optional -d <ms> */
    const char *mode = "interactive", *seed_file = NULL;
    char seed_desc[512] = "";
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "-d") && i + 1 < argc) {
            dl_chunk_delay_ms = atoi(argv[++i]);
        } else if (i == 1 && (!strcmp(argv[i], "seed") || !strcmp(argv[i], "auto"))) {
            mode = argv[i];
        } else if (!strcmp(mode, "seed") && !seed_file) {
            seed_file = argv[i];
        } else if (!strcmp(mode, "seed")) {
            snprintf(seed_desc + strlen(seed_desc), sizeof seed_desc - strlen(seed_desc),
                     "%s%s", seed_desc[0] ? "_" : "", argv[i]);
        } else {
            usage(argv[0]);
        }
    }
    if (!strcmp(mode, "seed") && !seed_file) usage(argv[0]);

    read_configs();
    find_my_ip();
    mkdir(shared_dir, 0755);    /* ok if they already exist */
    mkdir(CACHE_DIR, 0755);

    printf("%s %s: started at %s:%d | tracker %s:%d | shared folder '%s' | update every %ds\n",
           ts_now(), peer_name, my_ip, my_port, tracker_ip, tracker_port,
           shared_dir, update_interval);

    pthread_t srv;
    if (pthread_create(&srv, NULL, server_thread, NULL) != 0) {
        fprintf(stderr, "Cannot start server thread\n");
        return 1;
    }

    pthread_t upd;                       /* periodic updatetracker every update_interval s */
    if (pthread_create(&upd, NULL, updater_thread, NULL) != 0)
        fprintf(stderr, "Cannot start updater thread\n");
    else
        pthread_detach(upd);

    if (!strcmp(mode, "seed")) {
        char args[800];
        snprintf(args, sizeof args, "%s %s", seed_file, seed_desc);
        share_file(args);
        resume_incomplete();
        while (1) pause();               /* keep serving until killed */
    }
    if (!strcmp(mode, "auto")) {
        run_auto();                      /* also resumes anything listed that is incomplete */
        while (1) pause();
    }

    /* Interactive mode */
    resume_incomplete();
    print_help();
    char line[MAXLINE];
    while (printf("%s> ", peer_name), fflush(stdout), fgets(line, sizeof line, stdin)) {
        strip_message(line);         /* also accepts "<REQ LIST>" */
        if (line[0] == '\0') continue;

        if (!strcmp(line, "quit") || !strcmp(line, "exit")) break;
        if (!strcmp(line, "help")) { print_help(); continue; }
        if (!strncmp(line, "share ", 6)) { share_file(line + 6); continue; }

        if (!strncmp(line, "GET ", 4)) {             /* fetch tracker file, then download */
            char track[256];
            size_t tl;
            if (sscanf(line, "GET %255s", track) != 1 || (tl = strlen(track)) <= 6 ||
                strcmp(track + tl - 6, ".track") != 0) {
                printf("Usage: GET filename.track\n");
                continue;
            }
            track[tl - 6] = '\0';
            fetch_and_download(track, 0);
            continue;
        }

        if (strcmp(line, "REQ LIST") && strncmp(line, "createtracker ", 14) &&
            strncmp(line, "updatetracker ", 14)) {
            printf("Unknown command. Type 'help'.\n");
            continue;
        }

        printf("%s %s: %s\n", ts_now(), peer_name, line);
        char *reply = tracker_request(line);
        if (!reply) continue;
        print_reply(reply);
        free(reply);
    }

    printf("%s terminated\n", peer_name);
    return 0;
}
