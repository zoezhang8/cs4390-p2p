#ifndef DOWNLOAD_H
#define DOWNLOAD_H

/* Multithreaded segment download.
 *
 *  - DL_DEFAULT_THREADS worker threads take DL_SEGMENT_SIZE segments in order
 *    (each thread gets mutually exclusive segments)
 *  - each segment is fetched in <=1024-byte chunks over one TCP connection from
 *    the newest-timestamp peer whose range covers it, falling back to the next
 *    peer on failure
 *  - after each segment, `updatetracker` reports the contiguous range from
 *    byte 0 that this peer now holds
 *  - progress is kept in cache/<file>.track.seg so an interrupted download
 *    resumes where it stopped instead of starting over
 *  - at the end the file size and MD5 are verified
 */

#define DL_SEGMENT_SIZE    65536
#define DL_CHUNK_SIZE      1024
#define DL_DEFAULT_THREADS 4

/* Name printed at the start of every log line (e.g. "Peer3"). Set by peer.c. */
extern const char *dl_name;

/* Pause after each 1024-byte chunk, in milliseconds (0 = full speed).
 * Set by peer.c from the command line (the demo script reads it from demo.cfg). */
extern int dl_chunk_delay_ms;

/* Provided by peer.c: write the 32-char lowercase hex MD5 of the file at `path`
 * into out_hex. Return 0 on success, -1 on error. */
int dl_compute_md5(const char *path, char out_hex[33]);

/* Download the file described by the cached tracker file `track_path`
 * into `save_dir`. my_ip/my_port identify THIS peer (used to skip ourselves
 * as a source and in updatetracker). Returns 0 on success (size + MD5 verified,
 * cached tracker file and progress file deleted), -1 on failure (progress kept
 * so the next call resumes). */
int download_file(const char *track_path, const char *save_dir,
                  const char *my_ip, int my_port,
                  const char *tracker_ip, int tracker_port,
                  int nthreads);

#endif
