#include "planning/hive_symlink.hpp"

#include "core/hive_location.hpp"
#include "planning/hive_multi_file_reader.hpp"
#include "planning/hive_query_cache.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/common/query_context.hpp"
#include "utf8proc_wrapper.hpp"

namespace duckdb {

constexpr idx_t HiveSymlinkLimits::MANIFESTS_PER_LOCATION;
constexpr idx_t HiveSymlinkLimits::BYTES_PER_MANIFEST;
constexpr idx_t HiveSymlinkLimits::BYTES_PER_LOCATION;
constexpr idx_t HiveSymlinkLimits::BYTES_PER_LINE;
constexpr idx_t HiveSymlinkLimits::PATTERNS_PER_LOCATION;
constexpr idx_t HiveSymlinkLimits::FILES_PER_QUERY;

//! Any one character: a '?' left in a path could be read as the start of S3 URL parameters (s3_endpoint, ...)
static constexpr const char *ANY_CHARACTER = "[!\x01]";

//! A lower-case scheme and repeated '/' collapsed (but not the scheme's '//'), as Hadoop's Path normalizes it
static string NormalizeLocation(const string &location) {
	auto scheme_end = location.find("://");
	idx_t start = scheme_end == string::npos ? 0 : scheme_end + 3;
	string result = StringUtil::Lower(location.substr(0, start));
	for (idx_t i = start; i < location.size(); i++) {
		if (location[i] == '/' && result.size() > start && result.back() == '/') {
			continue;
		}
		result += location[i];
	}
	return result;
}

//! Why a manifest line is not a path to follow, or nullptr. Sets 'target' to the file or glob to read
static const char *ParseTarget(const string &line, string &target) {
	if (line.size() > HiveSymlinkLimits::BYTES_PER_LINE) {
		return "is too long";
	}
	for (auto c : line) {
		if (static_cast<uint8_t>(c) < 0x20 || c == 0x7F) {
			return "holds a control character";
		}
	}
	if (!Utf8Proc::IsValid(line.c_str(), line.size())) {
		return "is not valid UTF-8";
	}
	if (!IsS3Scheme(LocationScheme(line))) {
		return "is not an s3://, s3a:// or s3n:// path";
	}
	auto path = NormalizeLocation(line);
	auto bucket_start = path.find("://") + 3;
	auto bucket_end = path.find('/', bucket_start);
	if (bucket_end == string::npos || bucket_end == bucket_start) {
		return "does not name a bucket and a key";
	}
	// anything else could change the host the request is sent to
	auto bucket = path.substr(bucket_start, bucket_end - bucket_start);
	for (auto c : bucket) {
		if (!StringUtil::CharacterIsAlphaNumeric(c) && c != '.' && c != '-' && c != '_') {
			return "has a bucket name with a character S3 does not allow";
		}
	}
	if (bucket == "." || bucket == "..") {
		return "has a bucket name with a character S3 does not allow";
	}
	for (auto &segment : StringUtil::Split(path.substr(bucket_end + 1), '/')) {
		if (segment == "." || segment == "..") {
			return "has a '.' or '..' path segment";
		}
	}
	if (path.find('\\') != string::npos) {
		return "holds a backslash";
	}
	if (path.find("**") != string::npos) {
		return "holds a recursive wildcard '**'";
	}
	bool in_brackets = false;
	target.clear();
	for (auto c : path) {
		if (c == '[') {
			in_brackets = true;
		} else if (c == ']') {
			in_brackets = false;
		}
		if (c != '?') {
			target += c;
		} else if (in_brackets) {
			return "holds a '?' inside brackets";
		} else {
			target += ANY_CHARACTER;
		}
	}
	if (target.back() == '/') {
		target += "*";
	}
	return nullptr;
}

//! Calls 'add' with every data file the glob 'pattern' matches. Like Hadoop's input listing, hidden (_* and .*) files,
//! directory placeholders and empty objects are skipped
template <class FUNC>
static void ForEachMatch(ClientContext &context, const HiveScanInfo &scan_info, const string &pattern, FUNC &&add) {
	auto &fs = FileSystem::GetFileSystem(context);
	auto listing = fs.GlobFileList(pattern, FileGlobOptions::ALLOW_EMPTY);
	MultiFileListScanData scan;
	listing->InitializeScan(scan);
	OpenFileInfo file;
	while (listing->Scan(scan, file)) {
		if (context.IsInterrupted()) {
			throw InterruptException();
		}
		if (!IsDataFile(file, file.path.substr(0, file.path.find_last_of('/') + 1))) {
			continue;
		}
		if (file.path.find('?') != string::npos) {
			throw InvalidInputException("Hive table '%s' is a symlink table and lists a file with a '?' in its name, "
			                            "which can not be read safely",
			                            scan_info.Describe());
		}
		add(file);
	}
}

//! Whether 'path' is below 'location', which it is then spelled like: a secret is picked by the literal prefix
static bool RebaseBelow(string &path, const string &location) {
	auto base = NormalizeLocation(location);
	StringUtil::RTrim(base, "/");
	auto prefix = ComparableLocation(base);
	auto comparable = ComparableLocation(path);
	// a base with a glob character would match other directories
	if (prefix.empty() || LocationHasGlob(base) || !StringUtil::StartsWith(comparable, prefix + "/")) {
		return false;
	}
	path = base + comparable.substr(prefix.size());
	return true;
}

static vector<OpenFileInfo> ReadManifests(ClientContext &context, const HiveScanInfo &scan_info,
                                          const string &location) {
	auto &fs = FileSystem::GetFileSystem(context);
	auto directory = NormalizeLocation(location);
	StringUtil::RTrim(directory, "/");
	vector<OpenFileInfo> result;
	if (directory.empty()) {
		return result;
	}
	if (LocationHasGlob(directory)) {
		throw InvalidInputException("Hive table '%s' is a symlink table at '%s': a location with *, ? or [ can not be "
		                            "listed",
		                            scan_info.Describe(), location);
	}
	vector<OpenFileInfo> manifests;
	ForEachMatch(context, scan_info, directory + "/*", [&](OpenFileInfo &manifest) {
		if (manifests.size() >= HiveSymlinkLimits::MANIFESTS_PER_LOCATION) {
			throw InvalidInputException("Hive table '%s' is a symlink table with more than %llu manifests in '%s'",
			                            scan_info.Describe(), HiveSymlinkLimits::MANIFESTS_PER_LOCATION, location);
		}
		manifests.push_back(manifest);
	});
	idx_t location_bytes = 0;
	unordered_set<string> patterns;
	auto cache = HiveQueryCache::Get(context);
	unordered_set<string> seen;
	auto check_file_count = [&](idx_t files) {
		if (files > HiveSymlinkLimits::FILES_PER_QUERY) {
			throw InvalidInputException(
			    "Hive table '%s' is a symlink table: the manifests read by this query list more "
			    "than %llu files",
			    scan_info.Describe(), HiveSymlinkLimits::FILES_PER_QUERY);
		}
	};
	auto add = [&](OpenFileInfo &file) {
		if (!seen.insert(ComparableLocation(file.path)).second) {
			return;
		}
		check_file_count(cache->symlink_files + result.size() + 1);
		CarryFileSecret(file, scan_info.file_secret);
		result.push_back(std::move(file));
	};
	for (auto &manifest : manifests) {
		CarryFileSecret(manifest, scan_info.file_secret);
		auto handle = fs.OpenFile(manifest, FileFlags::FILE_FLAGS_READ);
		auto size = handle->GetFileSize();
		location_bytes += size;
		if (size > HiveSymlinkLimits::BYTES_PER_MANIFEST || location_bytes > HiveSymlinkLimits::BYTES_PER_LOCATION) {
			throw InvalidInputException(
			    "Hive table '%s' is a symlink table whose manifest '%s' is too large: a manifest "
			    "may hold %llu bytes, and the manifests of a location %llu together",
			    scan_info.Describe(), manifest.path, HiveSymlinkLimits::BYTES_PER_MANIFEST,
			    HiveSymlinkLimits::BYTES_PER_LOCATION);
		}
		string content(size, '\0');
		if (size > 0) {
			handle->Read(QueryContext(context), &content[0], size, 0);
		}
		idx_t line_number = 0;
		// skips a UTF-8 byte order mark, as Hadoop's line reader does
		for (idx_t start = StringUtil::StartsWith(content, "\xEF\xBB\xBF") ? 3 : 0; start < content.size();) {
			if (context.IsInterrupted()) {
				throw InterruptException();
			}
			auto end = content.find('\n', start);
			if (end == string::npos) {
				end = content.size();
			}
			auto line = content.substr(start, end - start);
			start = end + 1;
			line_number++;
			StringUtil::Trim(line);
			if (line.empty()) {
				continue;
			}
			string target;
			auto error = ParseTarget(line, target);
			if (!error && !scan_info.file_secret.empty() && !RebaseBelow(target, location) &&
			    !RebaseBelow(target, scan_info.root_location)) {
				error = "is outside the table location, which a table read with its own credentials does not follow";
			}
			if (error) {
				// not the line itself: the file may be data that was never meant to be shown
				throw InvalidInputException("Hive table '%s' is a symlink table: line %llu of manifest '%s' %s",
				                            scan_info.Describe(), line_number, manifest.path, error);
			}
			if (!FileSystem::HasGlob(target)) {
				OpenFileInfo file(target);
				add(file);
				continue;
			}
			// a repeated line is not listed again
			if (!patterns.insert(target).second) {
				continue;
			}
			if (patterns.size() > HiveSymlinkLimits::PATTERNS_PER_LOCATION) {
				throw InvalidInputException("Hive table '%s' is a symlink table whose manifests in '%s' hold more than "
				                            "%llu wildcard or directory lines",
				                            scan_info.Describe(), location, HiveSymlinkLimits::PATTERNS_PER_LOCATION);
			}
			ForEachMatch(context, scan_info, target, add);
		}
	}
	// counted once read: a reading that fails is tried again, and other locations are read at the same time
	check_file_count(cache->symlink_files.fetch_add(result.size()) + result.size());
	return result;
}

vector<OpenFileInfo> ListSymlinkTargets(ClientContext &context, const HiveScanInfo &scan_info, const string &location) {
	// one reading per query: every list of a scan has to see the same files
	auto entry = HiveQueryCache::Get(context)->GetSymlinkTargets(scan_info.root_location + "\x1f" + location + "\x1f" +
	                                                             scan_info.file_secret);
	annotated_lock_guard<annotated_mutex> guard(entry->lock);
	if (!entry->files) {
		entry->files = make_shared_ptr<const vector<OpenFileInfo>>(ReadManifests(context, scan_info, location));
	}
	return *entry->files;
}

} // namespace duckdb
