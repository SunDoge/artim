#ifndef ARTIM_H_INCLUDED
#define ARTIM_H_INCLUDED

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct ArtimReader ArtimReader;
typedef struct ArtimWriter ArtimWriter;

/* Returned by value. json is owned UTF-8 JSON on every return, including
 * errors. Errors have a "message" field. Release json with artim_string_free
 * exactly once. Do not mutate it or release it with the caller's allocator. */
typedef struct ArtimResult {
    int32_t code;
    char *json;
} ArtimResult;

enum ArtimStatus {
    ARTIM_OK = 0,
    ARTIM_INVALID_ARGUMENT = 1,
    ARTIM_OPERATION_FAILED = 2,
    ARTIM_UNSUPPORTED = 3,
    ARTIM_INTERNAL_ERROR = 4
};

enum ArtimFeature {
    ARTIM_FEATURE_WRITER = 1u << 0,
    ARTIM_FEATURE_SQL = 1u << 1,
    ARTIM_FEATURE_HUGGINGFACE = 1u << 2,
    ARTIM_FEATURE_MODELSCOPE = 1u << 3,
    ARTIM_FEATURE_S3 = 1u << 4
};

/* All input strings are NUL-terminated UTF-8 and must remain valid until the
 * function returns. Only parameters marked optional can be NULL. Open takes
 * writable storage for a new handle. It initializes the slot to NULL before
 * opening and supplies a handle only on success. A successful close consumes
 * the handle. NULL is accepted by close and artim_string_free.
 *
 * Calls are synchronous. Serialize access to each handle, including close.
 * Handles must belong to the loaded library and match the function signature.
 * Across processes and handles, serialize writes to each registry directory.
 * Do not call the API from within a progress callback or active Tokio runtime.
 */
uint32_t artim_abi_version(void);
uint32_t artim_abi_features(void);
void artim_string_free(char *value);

/* Optional callback. It runs on the calling thread during pull, with a
 * borrowed JSON event valid until return. Keep the callback and context valid
 * until close. It must return normally and should hand off expensive work. */
typedef void (*ArtimProgress)(const char *event_json, void *context);

/* options_json is optional. Supported fields are snapshot_id, cache_dir,
 * proxy and bearer_token. Success returns the pinned snapshot document. */
ArtimResult artim_reader_open(const char *base_url, const char *options_json,
                              ArtimProgress progress, void *context,
                              ArtimReader **out_handle);
ArtimResult artim_reader_close(ArtimReader *reader);
/* Returns model records. The optional filter supports name and either a
 * version (exact string) or min_version (SemVer). */
ArtimResult artim_reader_models(const ArtimReader *reader, const char *filter_json);
ArtimResult artim_reader_artifacts(const ArtimReader *reader);
ArtimResult artim_reader_groups(const ArtimReader *reader);
ArtimResult artim_reader_plan(const ArtimReader *reader, const char *group_id);
ArtimResult artim_reader_pull_artifact(const ArtimReader *reader, const char *artifact_id,
                                       const char *directory);
ArtimResult artim_reader_pull_model(const ArtimReader *reader, const char *model_id,
                                    const char *directory);
ArtimResult artim_reader_pull_group(const ArtimReader *reader, const char *group_id,
                                    const char *directory);
/* Exported by libraries built with the sql feature. */
ArtimResult artim_reader_sql(const ArtimReader *reader, const char *query);

/* The following symbols are exported by libraries built with writer. */
ArtimResult artim_writer_open(const char *root, ArtimWriter **out_handle);
ArtimResult artim_writer_close(ArtimWriter *writer);
/* Returns a JSON BlobRef for inclusion in an artifact record. */
ArtimResult artim_writer_store_blob(const ArtimWriter *writer, const char *path);
/* Stage a JSON ArtifactRecord or installation group. Success returns the staging ID. */
ArtimResult artim_writer_stage_artifact(const ArtimWriter *writer, const char *record_json);
ArtimResult artim_writer_stage_model(const ArtimWriter *writer, const char *record_json);
ArtimResult artim_writer_stage_group(const ArtimWriter *writer, const char *group_id,
                                     const char *manifest_json);
/* Publish locally and return the snapshot document. */
ArtimResult artim_writer_publish(const ArtimWriter *writer);
/* Export the current, already published local snapshot. Success returns
 * backend, snapshot_id, sequence and revision (null for S3). See docs/sdk.md for
 * target_json fields and credentials. */
ArtimResult artim_writer_publish_to(const ArtimWriter *writer, const char *snapshot_id,
                                    const char *target_json);

#ifdef __cplusplus
}
#endif
#endif
