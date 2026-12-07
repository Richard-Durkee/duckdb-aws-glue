#include "catch.hpp"
#include "core/glue_types.hpp"
#include "duckdb.hpp"

using namespace duckdb;

TEST_CASE("Glue type names with several words", "[glue_types]") {
	REQUIRE(GlueTypes::ToLogicalType("timestamp with time zone") == LogicalType::TIMESTAMP_TZ);
	REQUIRE(GlueTypes::ToLogicalType("timestamp with local time zone") == LogicalType::TIMESTAMP_TZ);
	REQUIRE(GlueTypes::ToLogicalType("TIMESTAMP WITH TIME ZONE") == LogicalType::TIMESTAMP_TZ);
	// runs of whitespace are one space, and surrounding whitespace is dropped
	REQUIRE(GlueTypes::ToLogicalType("  timestamp  with \t time   zone  ") == LogicalType::TIMESTAMP_TZ);
	// the one-word spellings still work
	REQUIRE(GlueTypes::ToLogicalType("timestamptz") == LogicalType::TIMESTAMP_TZ);
	REQUIRE(GlueTypes::ToLogicalType("timestamp") == LogicalType::TIMESTAMP);
	REQUIRE(GlueTypes::ToLogicalType("timestamp_with_local_time_zone") == LogicalType::TIMESTAMP_TZ);
}

TEST_CASE("Glue type names keep reading as before around whitespace", "[glue_types]") {
	REQUIRE(GlueTypes::ToLogicalType("decimal (10, 2)") == LogicalType::DECIMAL(10, 2));
	REQUIRE(GlueTypes::ToLogicalType("varchar (20)") == LogicalType::VARCHAR);
	REQUIRE(GlueTypes::ToLogicalType("array<int >") == LogicalType::LIST(LogicalType::INTEGER));
}

TEST_CASE("Glue type names with several words inside nested types", "[glue_types]") {
	REQUIRE(GlueTypes::ToLogicalType("array<timestamp with time zone>") ==
	        LogicalType::LIST(LogicalType::TIMESTAMP_TZ));
	REQUIRE(GlueTypes::ToLogicalType("array <timestamp with time zone >") ==
	        LogicalType::LIST(LogicalType::TIMESTAMP_TZ));
	REQUIRE(GlueTypes::ToLogicalType("map<string, timestamp with time zone>") ==
	        LogicalType::MAP(LogicalType::VARCHAR, LogicalType::TIMESTAMP_TZ));
	auto row = GlueTypes::ToLogicalType("struct<a b:timestamp with time zone,c:int>");
	REQUIRE(row.id() == LogicalTypeId::STRUCT);
	REQUIRE(StructType::GetChildType(row, 0) == LogicalType::TIMESTAMP_TZ);
	REQUIRE(StructType::GetChildName(row, 0) == "a b");
	REQUIRE(StructType::GetChildType(row, 1) == LogicalType::INTEGER);
}

TEST_CASE("Glue type names that are still refused", "[glue_types]") {
	REQUIRE_THROWS(GlueTypes::ToLogicalType("timestamp with time"));
	REQUIRE_THROWS(GlueTypes::ToLogicalType("int foo"));
	REQUIRE_THROWS(GlueTypes::ToLogicalType("double precision"));
	REQUIRE_THROWS(GlueTypes::ToLogicalType("timestamp with time zone extra"));
	REQUIRE_THROWS(GlueTypes::ToLogicalType(""));
	REQUIRE_THROWS(GlueTypes::ToLogicalType("array<>"));
}
