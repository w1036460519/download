#ifndef DOWNLOAD_H
#define DOWNLOAD_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Business inputs and results are NUL-terminated UTF-8 JSON strings.
 * Every result contains code, msg and data.
 * Inputs are borrowed for the call. Release each result once with release_task_result.
 * Missing or null file_selection preserves the selection; [] selects all files.
 */
uint32_t download_abi_version(void);
char *init(const char *config);
char *set_config(const char *config);
void destroy(void);
char *add_task(const char *params);
char *pause_task(const char *params);
char *resume_task(const char *params);
char *delete_task(const char *params);
char *get_task(const char *params);
char *parse_task(const char *params);
/* Lists all tasks. The reserved argument may be NULL. */
char *list_tasks(const char *reserved);
char *get_files(const char *request);
void release_task_result(char *result);

/* The callback must dispatch asynchronously. Unregister with NULL.
 * Claim the batch before reading json. A successful claim transfers ownership
 * to the caller. Copy the returned pointer and call release_task_result once.
 * A NULL return means the callback pointer must not be read or freed.
 */
void set_progress_callback(void (*callback)(uint64_t batch_id, char *json));
char *claim_task_event(uint64_t batch_id, char *json);

#ifdef __cplusplus
}  /* extern "C" */
#endif

#endif  /* DOWNLOAD_H */
