#include "catch.hpp"
#include "api/glue_api_util.hpp"

using namespace duckdb;

TEST_CASE("IsOfOtherAccount tells entries of another account", "[glue][cross_account]") {
	const string account = "111122223333";
	const string other = "999999999999";

	// nothing is refused when any account is allowed
	REQUIRE_FALSE(IsOfOtherAccount("", other, false, ""));

	// an entry of the account, in its default or in a child catalog
	REQUIRE_FALSE(IsOfOtherAccount(account, account, false, ""));
	REQUIRE_FALSE(IsOfOtherAccount(account, account + ":s3tablescatalog/bucket", false, ""));
	REQUIRE_FALSE(IsOfOtherAccount(account, account, true, account));

	// an entry of another account, or a resource link to one
	REQUIRE(IsOfOtherAccount(account, other, false, ""));
	REQUIRE(IsOfOtherAccount(account, other + ":s3tablescatalog/bucket", false, ""));
	REQUIRE(IsOfOtherAccount(account, account, true, other));

	// a CatalogId Glue does not report is not told to be of the account
	REQUIRE(IsOfOtherAccount(account, "", false, ""));
	REQUIRE(IsOfOtherAccount(account, account, true, ""));
}
