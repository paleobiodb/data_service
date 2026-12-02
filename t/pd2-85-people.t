# -*- mode: cperl -*-
#
# PBDB 1.2
# --------
#
# The purpose of this file is to test the operations /data1.2/people/single, people/list,
# and people/me, which return database contributors, and the contributors in the
# combined auto-completion.
#
# Added by Claude under the guidance of Michael McClennen.
#
# These tests run against the live data, so they check that the results are consistent
# with each other rather than checking exact counts. The subtest of people/me and of the
# login identifiers uses the test session data, and is skipped if the server is not in
# test mode. Each subtest fetches everything it needs, and does not depend on the others.

use strict;

use Test::More tests => 8;

use lib qw(lib ../lib t);

use Tester;


# Use the following contributors in the tests. If these ever become unsuitable, they can
# be replaced with other values here.

my $PERSON = 'prs:4';			# a contributor
my $NAME = 'Alroy';			# their last name
my $OTHER = 'prs:7';			# another contributor

# Start by creating an instance of the Tester class, with which to conduct the
# following tests.

my $T = Tester->new({ prefix => 'data1.2' });

# Make sure that the test server is using the real session data. A test file run earlier
# may have left the test session data enabled. A server that is not in test mode always
# uses the real session data.

my $test_mode = $T->test_mode_nocheck('session_data', 'disable');

BAIL_OUT("could not deselect test session data")
    unless $test_mode || $T->has_error_like(qr{not in test mode});


# Return the identifiers of a list of records.

sub record_ids {
    
    return map { $_->{oid} } @_;
}


# Return the records fetched by the specified URL, allowing an empty result.

sub fetch_any {
    
    my ($url, $label) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    return $T->fetch_records($url, $label, { no_records_ok => 1 });
}


# Check people/single.

subtest 'people/single' => sub {
    
    my ($p) = $T->fetch_records("/people/single.json?id=$PERSON", "by identifier");
    my ($n) = $T->fetch_records("/people/single.json?id=" . ($PERSON =~ /(\d+)/)[0], "by number");
    
    return unless $p;
    
    is( $p->{oid}, $PERSON, "the identifier gives the contributor" );
    like( $p->{nam}, qr{$NAME}, "with their name" );
    is_deeply( $n, $p, "the number gives the same" );
    
    my ($c) = $T->fetch_records("/people/single.json?id=$PERSON&show=crmod", "show=crmod");
    
    ok( $c->{dcr}, "show=crmod gives the creation date" );
    
    $T->fetch_nocheck("/people/single.json?id=999999999", "unknown");
    
    $T->ok_response_code('404', "an unknown contributor gets a 404 response");
};


# Check people/list. 'id' was ignored, so that every contributor was returned; most
# contributors were identified by their login account rather than 'prs:'; and 'rowcount'
# reported 0.

subtest 'people/list' => sub {
    
    my @two = $T->fetch_records("/people/list.json?id=$PERSON,$OTHER", "id");
    
    is_deeply( [ sort { $a cmp $b } record_ids(@two) ], [ sort { $a cmp $b } $PERSON, $OTHER ], "id gives those contributors" );
    
    my ($single) = $T->fetch_records("/people/single.json?id=$PERSON", "people/single");
    my ($listed) = grep { $_->{oid} eq $PERSON } @two;
    
    # The record type is given by people/list but not by people/single.
    
    my %listed = %{$listed || {}};
    delete $listed{typ};
    
    is_deeply( \%listed, $single, "with the values people/single gives" );
    
    my @bad = fetch_any("/people/list.json?id=foo", "bad id");
    
    is( scalar(@bad), 0, "a bad id selects nothing" );
    $T->ok_warning_like(qr{id}, "with a warning");
    
    my @all = $T->fetch_records("/people/list.json?all_records", "all");
    
    ok( @all > 100 && ! grep( { $_->{oid} !~ /^prs:\d+$/ } @all ),
	"every contributor is identified by 'prs:'" );
    ok( ! grep( { ! $_->{nam} } @all ), "and has a name" );
    
    $T->fetch_records("/people/list.json?all_records&rowcount&limit=5", "rowcount");
    
    is( $T->get_meta('last', 'records_found'), scalar(@all), "rowcount gives the number" );
    
    my @named = $T->fetch_records("/people/list.json?name=%$NAME%", "name");
    
    ok( @named && ! grep( { $_->{nam} !~ /$NAME/i } @named ), "name selects by name" );
    ok( grep( { $_->{oid} eq $PERSON } @named ), "including the contributor" );
};


# Check the date filters of people/list, which were ignored. A date divides the
# contributors with a creation date.

subtest 'people/list dates' => sub {
    
    my @all = $T->fetch_records("/people/list.json?all_records&show=crmod", "all");
    my @before = fetch_any("/people/list.json?all_records&created_before=2015-01-01", "before");
    my @after = fetch_any("/people/list.json?all_records&created_after=2015-01-01", "after");
    
    return unless @all;
    
    my %dated = map { $_->{oid} => 1 } grep { $_->{dcr} } @all;
    my %seen;
    $seen{$_}++ foreach record_ids(@before, @after);
    
    ok( @before && @before < @all, "created_before selects some of the contributors" );
    ok( ! grep( { $_ > 1 } values %seen ), "before and after do not overlap" );
    is( scalar(keys %seen), scalar(keys %dated), "and together are those with a creation date" );
};


# Check people/me and the lookup by login identifier, with the test session data. The
# identifier of a login account requires a login, and 'show=crmod' with it failed because
# of a misspelled field name.

subtest 'people/me and login identifiers' => sub {
    
    $T->fetch_nocheck("/people/me.json", "people/me without a login");
    
    $T->ok_response_code('401', "people/me without a login gets a 401 response");
    
    my $test_mode = $T->test_mode_nocheck('session_data', 'enable');
    
    SKIP: {
	skip "the server is not in test mode", 1 unless $test_mode;
	
	$T->set_cookie('session_id', 'SESSION-ENTERER');
	
	my ($me) = $T->fetch_records("/people/me.json", "people/me");
	
	is( $me && $me->{oid}, 'prs:39997', "people/me gives the logged-in contributor" );
	
	my ($wing) = $T->fetch_records("/people/single.json?id=USERID-ENTERER&show=crmod",
				       "by login identifier");
	
	is( $wing && $wing->{nam}, $me && $me->{nam}, "the login identifier gives the same person" );
	ok( $wing && $wing->{dcr} && $wing->{dmd}, "show=crmod gives the dates of the account" );
	
	$T->set_cookie('session_id', '');
	
	$T->fetch_nocheck("/people/single.json?id=USERID-ENTERER", "login identifier without a login");
	
	$T->ok_response_code('401', "a login identifier without a login gets a 401 response");
	
	$T->test_mode('session_data', 'disable');
    }
};


# Check the contributors in the combined auto-completion. A name with an apostrophe got a
# 500 response, because the name was put into the query unquoted.

subtest 'combined/auto' => sub {
    
    my @r = $T->fetch_records("/combined/auto.json?name=J $NAME&type=prs", "initial and name");
    
    ok( grep( { $_->{oid} eq $PERSON } @r ), "an initial and last name find the contributor" );
    
    my @quote = fetch_any("/combined/auto.json?name=J O'Brien&type=prs", "apostrophe");
    
    $T->ok_response_code('200', "a name with an apostrophe gets a 200 response");
};


# Check the errors for bad parameters.

subtest 'bad parameters' => sub {
    
    my @cases = ( [ "people/list.json", '400', qr{must specify|parameter}i, "no selector" ],
		  [ "people/list.json?all_records&foo=bar", '400', qr{parameter 'foo'}i,
		    "unknown parameter" ],
		  [ "people/single.json", '400', qr{parameter|id}i, "no identifier" ] );
    
    foreach my $c ( @cases )
    {
	my ($url, $code, $error, $label) = @$c;
	
	$T->fetch_nocheck("/$url", $label);
	
	$T->ok_response_code($code, "$label gets a $code response");
	$T->ok_error_like($error, "$label gets the proper error") if $error;
    }
};


# Check that the formats give the same contributors.

subtest 'formats' => sub {
    
    my @json = $T->fetch_records("/people/list.json?id=$PERSON,$OTHER&vocab=pbdb", "json");
    my @txt = $T->fetch_records("/people/list.txt?id=$PERSON,$OTHER", "txt");
    
    is_deeply( [ map { $_->{real_name} } @txt ], [ map { $_->{real_name} } @json ],
	       "txt gives the same contributors as json" );
};
