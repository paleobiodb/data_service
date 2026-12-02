# -*- mode: cperl -*-
#
# PBDB 1.2
# --------
#
# The purpose of this file is to test the operations /data1.2/eduresources/active,
# eduresources/list, eduresources/inactive, eduresources/single, and eduresources/tags,
# which return the educational resources.
#
# Added by Claude under the guidance of Michael McClennen. This file replaces
# pb2-70-eduresources.t.
#
# These tests run against the real resource tables, so they check that the results are
# consistent with each other rather than checking exact counts. The subtests that need a
# login use the test session data, and are skipped if the server is not in test mode. Each
# subtest fetches everything it needs, and does not depend on the others.

use strict;

# The number of tests depends on whether the server is in test mode, since each change of
# test mode that succeeds counts as a test.

use Test::More;

use lib qw(lib ../lib t);

use Tester;


# Use the following values in the tests. If these ever become unsuitable, they can be
# replaced with other values here.

my $TITLE_WORD = 'fossil';		# a word in the titles of several active resources
my $KEYWORD = 'fossil';			# a keyword of several active resources

# Start by creating an instance of the Tester class, with which to conduct the
# following tests.

my $T = Tester->new({ prefix => 'data1.2' });

# Use the test session data, so that the test sessions can log in, and the real resource
# tables. A server that is not in test mode always uses the real tables, and the subtests
# that need a login are skipped.

my $TEST_MODE = $T->test_mode_nocheck('session_data', 'enable');

$T->test_mode_nocheck('eduresources', 'disable') if $TEST_MODE;


# Return the records fetched by the specified URL, allowing an empty result.

sub fetch_any {
    
    my ($url, $label) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    return $T->fetch_records($url, $label, { no_records_ok => 1 });
}


# Return the identifiers of a list of records, in either vocabulary.

sub ids {
    
    return map { $_->{oid} // $_->{eduresource_no} } @_;
}


# Fetch the records for the specified URL as the specified test session.

sub fetch_as {
    
    my ($session, $url, $label) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    $T->set_cookie('session_id', $session);
    my @r = fetch_any($url, $label);
    $T->set_cookie('session_id', '');
    
    return @r;
}


# Check eduresources/active, which is public. The status of the active resources was not
# given.

subtest 'active' => sub {
    
    my @all = $T->fetch_records("/eduresources/active.json", "active");
    
    ok( @all > 10, "there are active resources" );
    ok( ! grep( { ($_->{sta} // '') !~ /^(?:active|changes)$/ } @all ), "each with its status" );
    ok( ! grep( { ! $_->{title} || ! $_->{url} } @all ), "and a title and URL" );
    
    my @two = $T->fetch_records("/eduresources/active.json?limit=2&offset=1&rowcount", "limit");
    
    is_deeply( [ ids(@two) ], [ ids(@all[1..2]) ], "limit and offset select the records" );
    is( $T->get_meta('last', 'records_found'), scalar(@all), "rowcount gives the number" );
    
    my ($one) = $T->fetch_records("/eduresources/single.json?id=$all[0]{oid}", "single");
    
    is( $one && $one->{title}, $all[0]{title}, "single gives the active resource without a login" );
    
    $T->fetch_nocheck("/eduresources/single.json?id=edr:999999999", "unknown");
    $T->ok_response_code('404', "an unknown resource gets a 404 response");
};


# Check the parameters 'title' and 'keyword'. The title had to match exactly. The keywords
# were put into the query as given, so that a quote got a 500 response, and a record was
# selected if it contained any of them.

subtest 'title and keyword' => sub {
    
    my @all = $T->fetch_records("/eduresources/active.json?vocab=pbdb", "active");
    
    my @titled = fetch_any("/eduresources/active.json?title=$TITLE_WORD&vocab=pbdb", "title");
    my @expected = grep { $_->{title} =~ /$TITLE_WORD/i } @all;
    
    ok( @expected, "some titles contain the word" );
    is_deeply( [ sort { $a <=> $b } ids(@titled) ], [ sort { $a <=> $b } map { $_->{eduresource_no} } @expected ],
	       "title selects the resources whose title contains it" );
    
    my @kw = fetch_any("/eduresources/active.json?keyword=$KEYWORD&vocab=pbdb", "keyword");
    my @kw_expected = grep { "$_->{title} $_->{description}" =~ /\b$KEYWORD\b/i } @all;
    
    ok( @kw_expected, "some resources contain the keyword" );
    is( scalar(@kw), scalar(@kw_expected), "keyword selects the resources containing it" );
    
    my $other = 'nosuchwordanywhere';
    my @both = fetch_any("/eduresources/active.json?keyword=$KEYWORD,$other", "two keywords");
    
    is( scalar(@both), 0, "two keywords select only the resources containing both" );
    
    my $quote = $T->fetch_nocheck("/eduresources/active.json?keyword=x%27y", "a quote");
    
    $T->ok_response_code('200', "a keyword with a quote gets a 200 response");
    
    my @dot = fetch_any("/eduresources/active.json?keyword=f.ssil", "a regular expression");
    
    is( scalar(@dot), 0, "special characters are matched literally" );
};


# Check the tags, and the selection by tag. Each tag is listed once for each resource.

subtest 'tags' => sub {
    
    my @tags = $T->fetch_records("/eduresources/tags.json", "tags");
    my ($tag) = sort { $b->{nrs} <=> $a->{nrs} } @tags;
    
    ok( @tags && $tag->{nrs} > 0, "the tags are listed with their counts" );
    
    my @by_id = fetch_any("/eduresources/active.json?tag=$tag->{oid}&vocab=pbdb", "tag by id");
    my @by_name = fetch_any("/eduresources/active.json?tag=$tag->{nam}&vocab=pbdb", "tag by name");
    
    ok( @by_id && ! grep( { ($_->{tags} // '') !~ /(?:^|, )\Q$tag->{nam}\E(?:,|$)/ } @by_id ),
	"tag selects the resources with the tag" );
    is_deeply( [ ids(@by_name) ], [ ids(@by_id) ], "the tag name selects the same" );
    
    my ($second) = grep { $_->{oid} ne $tag->{oid} && $_->{nrs} > 0 } @tags;
    my @two = fetch_any("/eduresources/active.json?tag=$tag->{oid},$second->{oid}&vocab=pbdb",
			"two tags");
    
    ok( ! grep( { my %n; grep { $n{$_}++ } split /, /, ($_->{tags} // '') } @two ),
	"each tag is listed once, when selecting by two tags" );
    
    my @bad = fetch_any("/eduresources/active.json?tag=nosuchtag", "unknown tag");
    
    is( scalar(@bad), 0, "an unknown tag selects nothing" );
    $T->ok_warning_like(qr{tag}, "with a warning");
};


# Check the larkin format of eduresources/active, which is used by the main website.

subtest 'larkin' => sub {
    
    my $response = $T->fetch_url("/eduresources/active.larkin", "larkin");
    my $body = $response && $T->decode_json_response($response);
    my @r = ref $body eq 'ARRAY' ? @$body : ref $body eq 'HASH' && ref $body->{records} eq 'ARRAY'
	? @{$body->{records}} : ();
    
    my @all = $T->fetch_records("/eduresources/active.json", "active");
    
    is( scalar(@r), scalar(@all), "larkin gives the active resources" );
    ok( ! grep( { ! $_->{id} || ! $_->{title} || ref $_->{tags} ne 'ARRAY' && defined $_->{tags} } @r ),
	"each with an id, a title, and a list of tags" );
};


# Check the operations that need a login. Without one, eduresources/list and
# eduresources/inactive get a 401 response.

subtest 'login required' => sub {
    
    foreach my $url ( "/eduresources/list.json?all_records", "/eduresources/inactive.json" )
    {
	$T->fetch_nocheck($url, "without login");
	$T->ok_response_code('401', "$url without a login gets a 401 response");
    }
};


# Check eduresources/list and eduresources/inactive for an administrator, with the
# superuser test session. eduresources/inactive got a 400 response, because it had no
# ruleset.

subtest 'administrator' => sub {
    
    plan skip_all => "the server is not in test mode" unless $TEST_MODE;
    
    my @all = fetch_as('SESSION-SUPERUSER', "/eduresources/list.json?all_records", "all");
    my @active = fetch_any("/eduresources/active.json", "active");
    my %status;
    $status{$_->{sta}}++ foreach @all;
    
    ok( @all > @active, "an administrator lists every resource" );
    ok( $status{active} && $status{pending}, "with every status" );
    
    my @pending = fetch_as('SESSION-SUPERUSER', "/eduresources/list.json?status=pending", "pending");
    
    is( scalar(@pending), $status{pending}, "status selects by status" );
    
    my @inactive = fetch_as('SESSION-SUPERUSER', "/eduresources/inactive.json", "inactive");
    
    is( scalar(@inactive), $status{inactive} // 0, "eduresources/inactive gives the inactive resources" );
    ok( ! grep( { $_->{sta} ne 'inactive' } @inactive ), "and only those" );
    
    my @list_active = fetch_as('SESSION-SUPERUSER', "/eduresources/list.json?all_records&active",
			       "list active");
    
    is_deeply( [ ids(@list_active) ], [ ids(@active) ], "list with 'active' gives the active resources" );
    
    my ($p) = fetch_as('SESSION-SUPERUSER', "/eduresources/single.json?id=$pending[0]{oid}&vocab=pbdb",
		       "single pending");
    
    is( $p && $p->{status}, 'pending', "single gives a pending resource to an administrator" );
};


# Check that a user who is not an administrator of the table sees only their own
# submissions. Every logged-in user could list every submission, with the submitter's
# email address; a user without an enterer number was shown every record whose enterer
# number is 0; and the filter by enterer was joined to the others without parentheses.

subtest 'other users' => sub {
    
    plan skip_all => "the server is not in test mode" unless $TEST_MODE;
    
    my @all = fetch_as('SESSION-SUPERUSER', "/eduresources/list.json?all_records&show=ent&vocab=pbdb",
		       "all as administrator");
    
    foreach my $session ( qw(SESSION-ENTERER SESSION-GUEST) )
    {
	# A record is the user's own if its enterer is the user, given by either their
	# person number or their login identifier.
	
	my ($me) = fetch_as($session, "/people/me.json", "people/me");
	my %me = map { $_ => 1 } grep { $_ } ($me && $me->{oid}, $me && ($me->{oid} =~ /(\d+)$/)[0]);
	
	my @r = fetch_as($session, "/eduresources/list.json?all_records&show=ent&vocab=pbdb", "list");
	my @mine = grep { $me{$_->{enterer_no} // ''} } @all;
	
	ok( %me, "$session has an identity" );
	is_deeply( [ sort { $a <=> $b } ids(@r) ], [ sort { $a <=> $b } ids(@mine) ],
		   "$session lists exactly their own resources" );
	
	my @pending = fetch_as($session, "/eduresources/list.json?status=pending&enterer=me&vocab=pbdb",
			       "pending");
	my @mine_pending = grep { $_->{status} eq 'pending' } @mine;
	
	is( scalar(@pending), scalar(@mine_pending), "$session: status with enterer=me selects among their own" );
	
	my ($other) = grep { $_->{status} eq 'pending' && ! $me{$_->{enterer_no} // ''} } @all;
	
	next unless $other;
	
	$T->set_cookie('session_id', $session);
	my $single = $T->fetch_nocheck("/eduresources/single.json?id=$other->{eduresource_no}&vocab=pbdb",
				       "single pending");
	$T->set_cookie('session_id', '');
	
	ok( $single->code eq '404' || $single->content !~ /"email"/,
	    "$session: single gives no private fields of another's submission" );
    }
};


# Check the documentation, which said that eduresources/list returned the active resources
# without a login.

subtest 'documentation' => sub {
    
    my $doc = $T->fetch_url("/eduresources/list_doc.pod", "list doc");
    
    like( $doc && $doc->content, qr{ requires \s you \s to \s be \s logged \s in }xs,
	  "eduresources/list requires a login" );
};


# Check that the formats give the same records.

subtest 'formats' => sub {
    
    my @json = $T->fetch_records("/eduresources/active.json?vocab=pbdb", "json");
    my @txt = $T->fetch_records("/eduresources/active.txt", "txt");
    
    is_deeply( [ map { $_->{title} } @txt ], [ map { $_->{title} } @json ], "txt gives the same records as json" );
};


done_testing();
