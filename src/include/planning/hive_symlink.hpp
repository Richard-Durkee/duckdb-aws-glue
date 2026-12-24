#pragma once

#include "duckdb/common/open_file_info.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {
class ClientContext;
struct HiveScanInfo;

//! The limits on what a symlink table's manifests may make a scan do
struct HiveSymlinkLimits {
	static constexpr idx_t MANIFESTS_PER_LOCATION = 10000;
	static constexpr idx_t BYTES_PER_MANIFEST = idx_t(64) * 1024 * 1024;
	static constexpr idx_t BYTES_PER_LOCATION = idx_t(256) * 1024 * 1024;
	static constexpr idx_t BYTES_PER_LINE = 4096;
	//! Wildcard and directory entries, each of which costs at least one listing
	static constexpr idx_t PATTERNS_PER_LOCATION = 10000;
	static constexpr idx_t FILES_PER_QUERY = 1000000;
};

//! The data files that the manifests directly below 'location' list (SymlinkTextInputFormat), each carrying the scan's
//! file secret. Manifests are data that anyone who can write the location controls: only S3 paths are followed, and a
//! scan with a file secret follows none outside the table and partition locations. Read once per query
vector<OpenFileInfo> ListSymlinkTargets(ClientContext &context, const HiveScanInfo &scan_info, const string &location);

} // namespace duckdb
