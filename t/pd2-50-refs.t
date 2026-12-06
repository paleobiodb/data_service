# -*- mode: cperl -*-
#
# PBDB 1.2
# --------
#
# The purpose of this file is to test the operations /data1.2/refs/single and refs/list,
# which return bibliographic references: their selection by identifier, author, year,
# title, publication, type, DOI, and full-text match, the date and person filters, the
# output formats and blocks, the counts of the records entered from each reference, and
# the ordering, including by relevance.
#
# Added by Claude under the guidance of Michael McClennen.
#
# These tests run against the live data, so they check that the results are consistent
# with each other and with the other operations rather than checking exact counts. Each
# subtest fetches everything it needs, and does not depend on the others.

use strict;

use feature 'unicode_strings';
use feature 'fc';

use Test::More tests => 21;

use List::Util qw(uniq);

use lib qw(lib ../lib t);

use Tester;
use CoreFunction qw(connectDB);
use TableDefs qw(%TABLE);
use CoreTableDefs;
use YAML qw(LoadFile);


# Use the following values in the tests. If these ever become unsuitable, they can be
# replaced with other values here.

my $AUTHOR = 'Raup';			# an author of references as first and second author
my $FIRST_AUTHOR = 'Foote';		# an author with references as first author
my $MATCH = 'mass extinction';		# words that match many reference titles
my $PUB_MATCH = 'paleobiology';		# a word that matches many publication titles
my $PUB_TITLE = 'Paleobiology';		# a publication with many references
my $REF_ID = 'ref:6930';		# a reference with all of the usual fields
my $FAMILY = 'Canidae';			# a family whose collections cite many references

# Start by creating an instance of the Tester class, with which to conduct the
# following tests.

my $T = Tester->new({ prefix => 'data1.2' });

# Make sure that the test server is using the real session data, so that the names of
# people can be looked up. A test file run earlier may have left the test session data
# enabled. A server that is not in test mode always uses the real session data.

my $test_mode = $T->test_mode_nocheck('session_data', 'disable');

BAIL_OUT("could not deselect test session data")
    unless $test_mode || $T->has_error_like(qr{not in test mode});


# Return the identifiers of a list of records.

sub record_ids {
    
    return map { $_->{oid} } @_;
}


# Return the number in an identifier such as 'ref:1234'.

sub id_num {
    
    my ($id) = @_;
    
    return ($id // '') =~ /(\d+)/ ? $1 : undef;
}


# Check that the two lists contain the same set of values. If not, report how many values
# were found in only one of them, and an example of each.

sub same_set_ok {
    
    my ($list1, $list2, $message) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    my %set1 = map { $_ => 1 } @$list1;
    my %set2 = map { $_ => 1 } @$list2;
    my @only1 = grep { ! $set2{$_} } keys %set1;
    my @only2 = grep { ! $set1{$_} } keys %set2;
    
    unless ( ok( ! @only1 && ! @only2, $message ) )
    {
	diag("    " . scalar(@only1) . " only in the first, for example '$only1[0]'") if @only1;
	diag("    " . scalar(@only2) . " only in the second, for example '$only2[0]'") if @only2;
    }
}


# Check that the records of the first two lists together are those of the third, with no
# record in both.

sub divides_ok {
    
    my ($list1, $list2, $all, $message) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    my %set1 = map { $_ => 1 } @$list1;
    my @both = grep { $set1{$_} } @$list2;
    
    same_set_ok( [ @$list1, @$list2 ], $all, $message );
    ok( ! @both, "and they do not overlap" ) ||
	diag("    " . scalar(@both) . " in both, for example '$both[0]'");
}


# Check that every record satisfies the specified condition. If not, report how many do
# not, and the first one.

sub all_ok {
    
    my ($records, $condition, $message) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    my @bad = grep { ! $condition->($_) } @$records;
    
    ok( @$records && ! @bad, $message ) ||
	diag("    " . (@$records ? scalar(@bad) . " of " . scalar(@$records) .
			 " do not, for example '$bad[0]{oid}'" : "no records"));
}


# Check that a list of values is in order, ascending or descending.

sub ordered_ok {
    
    my ($values, $dir, $numeric, $message) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    my @wrong = grep {
	my $c = $numeric ? $values->[$_] - $values->[$_-1] : $values->[$_] cmp $values->[$_-1];
	$dir eq 'asc' ? $c < -1e-6 : $c > 1e-6 } 1..$#$values;
    
    ok( @$values > 1 && ! @wrong, $message ) ||
	diag("    out of order at position " . ($wrong[0] // '?'));
}


# Return a string with case, accents, and trailing spaces removed, so that values can be
# compared the way the database collation compares them.

sub fold {
    
    my $s = shift // '';
    $s =~ s/\s+$//;
    
    return fc $s;
}


# Return the records fetched by the specified URL, allowing an empty result.

sub fetch_any {
    
    my ($url, $label) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    return $T->fetch_records($url, $label, { no_records_ok => 1 });
}


# Check the output formats. The text formats must give the same records, and RIS must
# give one entry for each.

subtest 'formats' => sub {
    
    my $url = "refs/list.%s?ref_author=$AUTHOR";
    
    my @txt = $T->fetch_records("/" . sprintf($url, 'txt'), "txt");
    
    return unless @txt;
    
    my @csv = $T->fetch_records("/" . sprintf($url, 'csv'), "csv");
    my @tsv = $T->fetch_records("/" . sprintf($url, 'tsv'), "tsv");
    my @json = $T->fetch_records("/" . sprintf($url, 'json') . "&vocab=pbdb", "json");
    
    is_deeply( \@csv, \@txt, "csv gives the same records as txt" );
    is_deeply( \@tsv, \@txt, "tsv gives the same records as txt" );
    is_deeply( [ map { $_->{reference_no} } @json ], [ map { $_->{reference_no} } @txt ],
	       "json gives the same references as txt" );
    
    my $response = $T->fetch_url("/" . sprintf($url, 'ris'), "ris");
    my $body = $response ? $response->decoded_content : '';
    my @entries = $body =~ /^TY  - /mg;
    
    is( scalar(@entries), scalar(@txt), "ris gives an entry for each reference" );
};


# Check refs/single and the selection of references by identifier.

subtest 'single and list by identifier' => sub {
    
    my $show = "show=both,counts,comments,ent,entname,crmod";
    
    my ($single) = $T->fetch_records("/refs/single.json?id=$REF_ID&$show", "refs/single");
    my ($list) = $T->fetch_records("/refs/list.json?ref_id=$REF_ID&$show", "refs/list");
    
    return unless $single;
    
    is_deeply( $single, $list, "refs/single gives the same values as refs/list" );
    ok( $single->{ref} && $single->{tit} && $single->{al1}, "show=both gives the formatted " .
	"reference and the fields" );
    ok( $single->{ath} && $single->{dcr}, "show=entname and crmod give their fields" );
    
    my @authors = $T->fetch_records("/refs/list.json?ref_author=$AUTHOR", "by author");
    my $ids = join(',', map { id_num($_) } record_ids(@authors));
    my @by_id = $T->fetch_records("/refs/list.json?ref_id=$ids", "ref_id");
    
    same_set_ok( [ record_ids(@by_id) ], [ record_ids(@authors) ], "ref_id selects those references" );
};


# Check the selection by author. 'ref_author' matches any of the authors, and
# 'ref_primary' the first author.

subtest 'authors' => sub {
    
    my @any = $T->fetch_records("/refs/list.json?ref_author=$AUTHOR", "ref_author");
    my @first = $T->fetch_records("/refs/list.json?ref_primary=$AUTHOR", "ref_primary");
    
    return unless @any;
    
    all_ok( \@any, sub { join(' ', map { $_[0]{$_} // '' } qw(al1 al2 oau)) =~ /\Q$AUTHOR/ },
	    "ref_author gives references with that author" );
    all_ok( \@first, sub { $_[0]{al1} =~ /^\Q$AUTHOR/ }, "ref_primary gives those of which it is the first author" );
    
    my %first = map { $_->{oid} => 1 } @first;
    
    ok( ! grep( { $_->{al1} =~ /^\Q$AUTHOR/ && ! $first{$_->{oid}} } @any ),
	"ref_primary includes all of them" );
    
    my @two = fetch_any("/refs/list.json?ref_author=$FIRST_AUTHOR and $AUTHOR", "two authors");
    
    all_ok( \@two, sub { $_[0]{al1} =~ /^\Q$FIRST_AUTHOR/ && $_[0]{al2} =~ /^\Q$AUTHOR/ },
	    "'X and Y' gives references with those first and second authors" );
};


# Check the selection by year, title, publication, type, and DOI.

subtest 'year, title, publication, type, DOI' => sub {
    
    my @all = $T->fetch_records("/refs/list.json?ref_author=$AUTHOR", "all");
    
    return unless @all;
    
    my @years = sort { $a <=> $b } uniq map { $_->{pby} } @all;
    my $mid = $years[int(@years / 2)];
    
    my @before = fetch_any("/refs/list.json?ref_author=$AUTHOR&ref_pubyr=-" . ($mid - 1), "before");
    my @from = fetch_any("/refs/list.json?ref_author=$AUTHOR&ref_pubyr=$mid-", "from");
    my @one = fetch_any("/refs/list.json?ref_author=$AUTHOR&ref_pubyr=$mid", "one year");
    
    divides_ok( [ record_ids(@before) ], [ record_ids(@from) ], [ record_ids(@all) ],
		"a year divides the references" );
    all_ok( \@one, sub { $_[0]{pby} == $mid }, "ref_pubyr=$mid gives references of that year" );
    
    my @pub = $T->fetch_records("/refs/list.json?pub_title=$PUB_TITLE&ref_pubyr=2010-2012",
				"pub_title");
    
    # A title matches if it contains the words. 'ref_title' also matches the publication
    # title of a reference with no title of its own.
    
    all_ok( \@pub, sub { fold($_[0]{pbt}) =~ /\Q@{[fold $PUB_TITLE]}/ },
	    "pub_title selects the publications whose title contains it" );
    
    my @title = $T->fetch_records("/refs/list.json?ref_title=%25extinction%25&ref_pubyr=2010-2011",
				  "ref_title");
    
    all_ok( \@title, sub { ($_[0]{tit} || $_[0]{pbt}) =~ /extinction/i },
	    "ref_title with wildcards matches the title" );
    
    # Characters with a meaning in a regular expression match themselves. With '+',
    # unrelated titles were selected, and a backslash got a 500 response.
    
    foreach my $value ( 'C%2B%2B', 'Paleo%7C', 'a%5C', 'xq(%5B' )
    {
	my @r = fetch_any("/refs/list.json?ref_title=$value&ref_pubyr=2010", "ref_title=$value");
	
	$T->ok_response_code('200', "ref_title=$value gets a 200 response");
	is( scalar(@r), 0, "and no references" );
    }
    
    my @book = $T->fetch_records("/refs/list.json?pub_type=book&ref_pubyr=2010", "pub_type");
    
    all_ok( \@book, sub { $_[0]{pty} eq 'book' }, "pub_type selects the type" );
    
    my ($doi) = grep { $_->{doi} } @pub;
    my @by_doi = $T->fetch_records("/refs/list.json?ref_doi=$doi->{doi}", "ref_doi");
    
    ok( grep( { $_->{oid} eq $doi->{oid} } @by_doi ), "ref_doi selects the reference with that DOI" );
};


# Check the full-text matching and the order by relevance. With 'pub_match' alone the
# default order was not by relevance, and 'order=relevance' was ignored, so that '.asc'
# did not reverse it.

subtest 'ref_match, pub_match, and relevance' => sub {
    
    my @ref = $T->fetch_records("/refs/list.json?ref_match=$MATCH&show=relevance&limit=200",
				"ref_match");
    my @pub = $T->fetch_records("/refs/list.json?pub_match=$PUB_MATCH&show=relevance&limit=200",
				"pub_match");
    
    return unless @ref && @pub;
    
    ordered_ok( [ map { $_->{rsc} } @ref ], 'desc', 1, "ref_match is ordered by relevance" );
    ordered_ok( [ map { $_->{rsc} } @pub ], 'desc', 1, "pub_match is ordered by relevance" );
    
    my @asc = $T->fetch_records("/refs/list.json?ref_match=$MATCH&show=relevance" .
				"&order=relevance.asc&limit=200", "relevance.asc");
    
    ordered_ok( [ map { $_->{rsc} } @asc ], 'asc', 1, "order=relevance.asc reverses it" );
    
    my @two = $T->fetch_records("/refs/list.json?ref_match=$MATCH&show=relevance" .
				"&order=pubyr,relevance&limit=200", "pubyr,relevance");
    
    my @wrong = grep { $two[$_]{pby} == $two[$_-1]{pby} && $two[$_]{rsc} > $two[$_-1]{rsc} }
	1..$#two;
    
    ok( @two > 1 && ! @wrong, "order=pubyr,relevance orders by relevance within each year" );
    
    my @both = $T->fetch_records("/refs/list.json?ref_match=mass&pub_match=$PUB_MATCH" .
				 "&show=relevance", "both");
    
    all_ok( \@both, sub { $_[0]{pbt} =~ /$PUB_MATCH/i }, "both together match both titles" );
};


# Check the other orders.

subtest 'order' => sub {
    
    my %ORDER = ( pubyr => [ sub { $_[0]{pby} }, 1, 'desc' ],
		  created => [ sub { $_[0]{dcr} }, 0, 'desc' ],
		  author => [ sub { fold($_[0]{al1}) }, 0, 'asc' ] );
    
    foreach my $order ( sort keys %ORDER )
    {
	my ($key, $numeric, $default) = @{$ORDER{$order}};
	
	foreach my $suffix ( '', '.asc', '.desc' )
	{
	    my $dir = $suffix ? substr($suffix, 1) : $default;
	    
	    my @r = $T->fetch_records("/refs/list.json?pub_title=$PUB_TITLE&ref_pubyr=2000-2005" .
				      "&order=$order$suffix&show=crmod", "order=$order$suffix");
	    
	    ordered_ok( [ map { $key->($_) } @r ], $dir, $numeric,
			"order=$order$suffix gives the references in $dir order" );
	}
    }
    
    # The default order is by author, and with all_records by identifier.
    
    my @default = $T->fetch_records("/refs/list.json?pub_title=$PUB_TITLE&ref_pubyr=2000-2005",
				    "default");
    
    ordered_ok( [ map { fold($_->{al1}) } @default ], 'asc', 0, "the default order is by author" );
    
    my @all = $T->fetch_records("/refs/list.json?all_records&limit=50", "all_records");
    
    ordered_ok( [ map { id_num($_->{oid}) } @all ], 'asc', 1,
		"with all_records, the default order is by identifier" );
};


# Check all_records, limit, offset, and rowcount.

subtest 'all_records, limit, offset, count' => sub {
    
    my @r = $T->fetch_records("/refs/list.json?all_records&limit=20&rowcount", "all_records");
    
    is( scalar(@r), 20, "limit=20 gives 20 references" );
    cmp_ok( $T->get_meta('last', 'records_found'), '>', 50000, "rowcount reports the number" );
    
    my @o = $T->fetch_records("/refs/list.json?all_records&limit=10&offset=10", "offset");
    
    is_deeply( [ record_ids(@o) ], [ record_ids(@r[10..19]) ], "offset skips the first references" );
};


# Check the date and person filters.

subtest 'dates and people' => sub {
    
    my @all = $T->fetch_records("/refs/list.json?pub_title=$PUB_TITLE&show=ent,crmod", "all");
    
    return unless @all;
    
    my @before = fetch_any("/refs/list.json?pub_title=$PUB_TITLE&refs_created_before=2010",
			   "created before");
    my @after = fetch_any("/refs/list.json?pub_title=$PUB_TITLE&refs_created_after=2010",
			  "created after");
    
    divides_ok( [ record_ids(@before) ], [ record_ids(@after) ], [ record_ids(@all) ],
		"refs_created_before and after make up all" );
    
    my %count;
    $count{$_->{eni}}++ foreach grep { $_->{eni} } @all;
    my ($person) = sort { $count{$b} <=> $count{$a} } keys %count;
    
    my @entered = fetch_any("/refs/list.json?pub_title=$PUB_TITLE&refs_entered_by=$person",
			    "refs_entered_by");
    
    same_set_ok( [ record_ids(@entered) ], [ record_ids(grep { $_->{eni} eq $person } @all) ],
		 "refs_entered_by gives the references entered by that person" );
};


# Check the counts of the records entered from each reference. The number of collections
# is the number for which it is a primary or secondary source. It was the number of
# collections with occurrences entered from it, so that most primary references of
# collections without such occurrences had a count of 0. These counts are computed when
# the tables are built, so this subtest fails until they are rebuilt.

subtest 'counts' => sub {
    
    my @colls = $T->fetch_records("/colls/list.json?base_name=$FAMILY&show=secref", "colls");
    
    return unless @colls;
    
    my %citing;
    
    foreach my $c ( @colls )
    {
	$citing{$_}++ foreach uniq($c->{rid}, @{$c->{rfs} || []});
    }
    
    my @refs = sort keys %citing;
    my @counts;
    
    while ( my @batch = splice(@refs, 0, 100) )
    {
	push @counts, fetch_any("/refs/list.json?ref_id=" . join(',', map { id_num($_) } @batch) .
				"&show=counts", "counts");
    }
    
    all_ok( \@counts, sub { ($_[0]{rcc} // 0) >= $citing{$_[0]{oid}} },
	    "each reference counts at least the collections of $FAMILY that cite it" );
    
    my @occs = $T->fetch_records("/occs/list.json?ref_id=$REF_ID", "occs/list ref_id");
    my ($ref) = $T->fetch_records("/refs/single.json?id=$REF_ID&show=counts", "refs/single");
    
    cmp_ok( $ref->{rco}, '>=', scalar(@occs), "the number of occurrences counts those occs/list gives" );
};


# Check the parameter count_id and the block 'collcounts'.

subtest 'collcounts' => sub {
    
    my ($coll) = $T->fetch_records("/colls/list.json?base_name=$FAMILY&limit=1", "a collection");
    
    return unless $coll;
    
    my @r = $T->fetch_records("/refs/list.json?ref_id=$coll->{rid}&show=collcounts" .
			      "&count_id=$coll->{oid}", "collcounts");
    my @occs = fetch_any("/occs/list.json?coll_id=$coll->{oid}&ref_id=$coll->{rid}", "occs");
    
    is( $r[0]{rcco}, scalar(@occs),
	"collcounts gives the number of occurrences of the collection from the reference" );
    
    $T->fetch_nocheck("/refs/list.json?ref_id=$coll->{rid}&show=collcounts", "no count_id");
    
    $T->ok_response_code('400', "show=collcounts without count_id gets a 400 response");
};


# Check refs/matchlocal, which finds references that match a partial set of attributes.
# A DOI alone got a 400 response, as did a publication title without a reference title;
# with 'ref_primary', or without an author, no reference was returned; 'loose' was
# ignored; and the identifiers had no prefix.

subtest 'refs/matchlocal' => sub {
    
    my ($ref) = $T->fetch_records("/refs/single.json?id=$REF_ID", "the reference");
    
    return unless $ref;
    
    my ($author) = $ref->{al1} =~ /^(\w+)/;
    my $title = $ref->{tit};
    
    my @r = $T->fetch_records("/refs/matchlocal.json?ref_author=$author&ref_title=$title",
			      "author and title");
    
    is( $r[0]{oid}, $REF_ID, "the reference is the best match for its author and title" );
    
    my @primary = $T->fetch_records("/refs/matchlocal.json?ref_primary=$author&ref_title=$title",
				    "ref_primary");
    
    is( $primary[0]{oid}, $REF_ID, "and for ref_primary" );
    
    my @no_author = $T->fetch_records("/refs/matchlocal.json?ref_title=$title" .
				      "&ref_pubyr=$ref->{pby}", "title and year");
    
    is( $no_author[0]{oid}, $REF_ID, "and for its title and year, with no author" );
    
    my @pub = $T->fetch_records("/refs/matchlocal.json?pub_title=$ref->{pbt}&ref_author=$author" .
				"&ref_pubyr=$ref->{pby}", "publication title");
    
    is( $pub[0]{oid}, $REF_ID, "and for its publication, author, and year" );
    
    # A DOI alone.
    
    my ($with_doi) = grep { $_->{doi} } $T->fetch_records("/refs/list.json?ref_author=$AUTHOR",
							  "references with a DOI");
    my @doi = $T->fetch_records("/refs/matchlocal.json?ref_doi=$with_doi->{doi}", "ref_doi");
    
    is( $doi[0]{oid}, $with_doi->{oid}, "a DOI alone gives the reference with that DOI" );
    
    # 'loose' returns matches below the threshold.
    
    my @strict = fetch_any("/refs/matchlocal.json?ref_title=$title&ref_author=Foobarbazia",
			   "wrong author");
    my @loose = fetch_any("/refs/matchlocal.json?ref_title=$title&ref_author=Foobarbazia&loose",
			  "loose");
    
    ok( ! grep( { $_->{oid} eq $REF_ID } @strict ), "with the wrong author the reference is not matched" );
    ok( grep( { $_->{oid} eq $REF_ID } @loose ), "with 'loose' it is" );
    
    $T->fetch_nocheck("/refs/matchlocal.json?ref_author=$author", "author alone");
    
    $T->ok_response_code('400', "an author alone gets a 400 response");
};


# Check the parameters of refs/matchext. A request that is rejected is checked here,
# since the others query an external service. A single attribute other than a DOI or a
# title passed the check.

subtest 'refs/matchext parameters' => sub {
    
    foreach my $params ( "ref_pubyr=2002", "ref_author=$AUTHOR" )
    {
	$T->fetch_nocheck("/refs/matchext.json?$params", "matchext $params");
	
	$T->ok_response_code('400', "$params alone gets a 400 response");
	$T->ok_error_like(qr{at least two}, "and the proper error");
    }
};


# Check refs/selected and refs/classic_select, which use the login session. Without a
# login, both get a 401 response. With an active session, refs/selected gives the
# reference selected in it; with an expired one, a 401 response saying so. An expired
# session was accepted. refs/classic_select is not called with a login, since it changes
# the session.

subtest 'refs/selected' => sub {
    
    foreach my $op ( "refs/selected.json", "refs/classic_select.json?ref_id=$REF_ID" )
    {
	$T->fetch_nocheck("/$op", "$op without a login");
	
	$T->ok_response_code('401', "$op without a login gets a 401 response");
    }
    
    my $dbh = connectDB('config.yml');
    
    my ($session_id, $refno) = $dbh->selectrow_array("
	SELECT session_id, reference_no FROM $TABLE{SESSION_DATA}
	WHERE enterer_no > 0 and
	    (expire_days is null or expire_days = 0 or
	     timestampdiff(day, record_date, now()) < expire_days)
	ORDER BY record_date desc LIMIT 1");
    
    my ($expired) = $dbh->selectrow_array("
	SELECT session_id FROM $TABLE{SESSION_DATA}
	WHERE enterer_no > 0 and expire_days > 0 and
	    timestampdiff(day, record_date, now()) >= expire_days
	ORDER BY record_date desc LIMIT 1");
    
    SKIP: {
	skip "there is no active login session", 1 unless $session_id;
	
	$T->set_cookie('session_id', $session_id);
	
	my @r = fetch_any("/refs/selected.json", "refs/selected");
	
	is( id_num($r[0]{oid}) // 0, $refno // 0, "refs/selected gives the selected reference" );
	
	$T->set_cookie('session_id', '');
    }
    
    SKIP: {
	skip "there is no expired login session", 2 unless $expired;
	
	$T->set_cookie('session_id', $expired);
	
	$T->fetch_nocheck("/refs/selected.json", "expired session");
	
	$T->ok_response_code('401', "an expired session gets a 401 response");
	$T->ok_error_like(qr{expired}, "saying that it has expired");
	
	$T->set_cookie('session_id', '');
    }
};


# Check refs/classic_select with the test session data, so that no real session is
# changed. It selects a reference for the session, which refs/selected then gives, and
# the value 0 deselects it. A guest cannot select a reference, and an expired session
# gets a 401 response saying so; the age of the session was not checked. This subtest
# is skipped if the server is not in test mode.

subtest 'refs/classic_select' => sub {
    
    my $test_mode = $T->test_mode_nocheck('session_data', 'enable');
    
    SKIP: {
	skip "the server is not in test mode", 1 unless $test_mode;
	
	my $config = LoadFile('config.yml');
	my $test_db = $config->{test_db};
	my $dbh = connectDB('config.yml');
	
	# An expired session, added for this subtest.
	
	my $EXPIRED = 'SESSION-EXPIRED-REFS';
	
	$dbh->do("DELETE FROM $test_db.session_data WHERE session_id = '$EXPIRED'");
	$dbh->do("INSERT INTO $test_db.session_data (session_id, user_id, authorizer_no,
			enterer_no, role, superuser, expire_days, record_date)
		  SELECT '$EXPIRED', user_id, authorizer_no, enterer_no, role, superuser, 1,
			now() - interval 2 day
		  FROM $test_db.session_data WHERE session_id = 'SESSION-ENTERER'");
	
	$T->set_cookie('session_id', 'SESSION-ENTERER');
	
	my ($selected) = $T->fetch_records("/refs/classic_select.json?ref_id=$REF_ID",
					   "classic_select");
	
	is( $selected && $selected->{oid}, $REF_ID, "classic_select returns the reference" );
	
	my ($now) = fetch_any("/refs/selected.json", "selected");
	
	is( $now && $now->{oid}, $REF_ID, "refs/selected then gives it" );
	
	fetch_any("/refs/classic_select.json?ref_id=0", "deselect");
	
	my @none = fetch_any("/refs/selected.json", "selected after deselecting");
	
	is( scalar(@none), 0, "ref_id=0 deselects it" );
	
	$T->fetch_nocheck("/refs/classic_select.json?ref_id=999999999", "unknown reference");
	
	$T->ok_response_code('404', "an unknown reference gets a 404 response");
	
	$T->set_cookie('session_id', 'SESSION-GUEST');
	
	$T->fetch_nocheck("/refs/classic_select.json?ref_id=$REF_ID", "guest");
	
	$T->ok_response_code('401', "a guest cannot select a reference");
	
	$T->set_cookie('session_id', $EXPIRED);
	
	foreach my $op ( "refs/classic_select.json?ref_id=$REF_ID", "refs/selected.json" )
	{
	    $T->fetch_nocheck("/$op", "expired $op");
	    
	    $T->ok_response_code('401', "$op with an expired session gets a 401 response");
	    $T->ok_error_like(qr{expired}, "saying that it has expired");
	}
	
	$T->set_cookie('session_id', '');
	
	$dbh->do("DELETE FROM $test_db.session_data WHERE session_id = '$EXPIRED'");
	$dbh->do("UPDATE $test_db.session_data SET reference_no = NULL
		  WHERE session_id = 'SESSION-ENTERER'");
	
	$T->test_mode('session_data', 'disable');
    }
};


# Check the vocabulary 'bibjson', which gives the same values under BibJSON names.

subtest 'vocab=bibjson' => sub {
    
    my @com = $T->fetch_records("/refs/list.json?ref_author=$AUTHOR", "com");
    my @bib = $T->fetch_records("/refs/list.json?ref_author=$AUTHOR&vocab=bibjson", "bibjson");
    
    return unless @com && @bib;
    
    is_deeply( [ map { $_->{id} } @bib ], [ record_ids(@com) ], "the same references, by 'id'" );
    
    my %com = map { $_->{oid} => $_ } @com;
    
    all_ok( \@bib, sub { my $c = $com{$_[0]{id}};
			 ($_[0]{title} // '') eq ($c->{tit} // '') && $_[0]{year} eq $c->{pby} },
	    "the title and year are those of the com vocabulary" );
    all_ok( \@bib, sub { my $c = $com{$_[0]{id}};
			 ref $_[0]{author} eq 'ARRAY' && $_[0]{author}[0]{lastname} eq $c->{al1} },
	    "the authors are given as a list, starting with the first author" );
};


# Check the filters that select by abbreviation, publication city, privacy, and regular
# expression.

subtest 'abbreviations, city, privacy, title_re' => sub {
    
    # An abbreviation is matched in parentheses in the title.
    
    my @abbr = $T->fetch_records("/refs/list.json?ref_abbr=USA&ref_pubyr=2000-2005", "ref_abbr");
    
    all_ok( \@abbr, sub { ($_[0]{tit} // '') =~ /[(][^)]*USA[^)]*[)]/ },
	    "ref_abbr selects titles with the abbreviation in parentheses" );
    
    my @pubabbr = $T->fetch_records("/refs/list.json?pub_abbr=CSIC", "pub_abbr");
    
    all_ok( \@pubabbr, sub { ($_[0]{pbt} // '') =~ /[(][^)]*CSIC[^)]*[)]/ },
	    "pub_abbr selects publication titles with the abbreviation in parentheses" );
    
    # The publication city, and its negation.
    
    my @all = $T->fetch_records("/refs/list.json?pub_title=Science&ref_pubyr=1960-1970&vocab=pbdb",
				"Science");
    my @city = fetch_any("/refs/list.json?pub_title=Science&ref_pubyr=1960-1970" .
			 "&pub_city=Washington&vocab=pbdb", "pub_city");
    my @not = fetch_any("/refs/list.json?pub_title=Science&ref_pubyr=1960-1970" .
			"&pub_city=!Washington&vocab=pbdb", "pub_city negated");
    
    all_ok( \@city, sub { ($_[0]{pubcity} // '') =~ /Washington/ },
	    "pub_city selects the references published in that city" );
    divides_ok( [ map { $_->{reference_no} } @city ], [ map { $_->{reference_no} } @not ],
		[ map { $_->{reference_no} } @all ], "pub_city and its negation make up all" );
    
    # No reference is currently marked private, so 'is_private' selects none and its
    # negation selects all.
    
    my @raup = $T->fetch_records("/refs/list.json?ref_author=$AUTHOR", "all of the author's");
    my @public = $T->fetch_records("/refs/list.json?ref_author=$AUTHOR&is_private=no", "is_private=no");
    my @private = fetch_any("/refs/list.json?ref_author=$AUTHOR&is_private", "is_private");
    
    same_set_ok( [ record_ids(@public) ], [ record_ids(@raup) ],
		 "is_private=no selects the references not marked private" );
    ok( ! grep( { ($_->{vol} // '') ne 'PRIVATE' } @private ),
	"is_private selects only those marked private" );
    
    # A regular expression is matched against the title, publication title, and first
    # author.
    
    my @re = $T->fetch_records("/refs/list.json?title_re=^Fossil preservation&ref_pubyr=1990-2000",
			       "title_re");
    
    all_ok( \@re, sub { join("\n", map { $_[0]{$_} // '' } qw(tit pbt al1)) =~ /^Fossil preservation/mi },
	    "title_re selects the references matching the expression" );
};


# Check the author list of the formatted reference. It must give the authors listed by
# the block 'authorlist' (from the table of reference authors where it has them), with
# initials, joined as "A", "A and B", or "A, B, and C". The table was not used, 'and' was
# put after the second author whatever the number of authors, and a period was added to
# a last name of one letter.

subtest 'formatted author list' => sub {
    
    # The field 'author' is left out when the formatted reference is shown, so the two
    # are fetched separately.
    
    my @refs = $T->fetch_records("/refs/list.json?ref_pubyr=2024-2026&show=formatted" .
				 "&limit=300&vocab=pbdb", "recent references");
    my @lists = $T->fetch_records("/refs/list.json?ref_pubyr=2024-2026&show=authorlist" .
				  "&limit=300&vocab=pbdb", "their authors");
    
    return unless @refs && @lists;
    
    my %author = map { $_->{reference_no} => $_->{author} } @lists;
    my (@bad, $checked, $many);
    
    foreach my $r ( @refs )
    {
	my @authors = @{$author{$r->{reference_no}} || []};
	
	next unless @authors;
	next if grep { ($_->{lastname} // '') =~ /,|et al/ } @authors;
	
	my @names = map { join(' ', grep { $_ ne '' } initials($_->{firstname}), $_->{lastname}) }
	    @authors;
	
	my $expected = @names == 1 ? $names[0]
		     : @names == 2 ? "$names[0] and $names[1]"
		     : join(', ', @names[0..$#names-1]) . ", and $names[-1]";
	
	$checked++;
	$many++ if @names > 3;
	
	# Initials stored in the reference record are given as they are, with or without
	# periods and spaces between them, so periods and spaces are not compared.
	
	(my $want = $expected) =~ s/[.\s]+/ /g;
	(my $got = $r->{formatted}) =~ s/[.\s]+/ /g;
	
	push @bad, "$r->{reference_no}: '$r->{formatted}' does not begin with '$expected'"
	    unless index($got, $want) == 0;
    }
    
    ok( $checked && $many, "found references with more than three authors" );
    ok( ! @bad, "the formatted author list gives each author, joined properly" ) ||
	diag("    " . scalar(@bad) . " of $checked differ, for example $bad[0]");
};


# Return the initials of a first name, as the formatted reference gives them.

sub initials {
    
    my ($first) = @_;
    
    return '' unless defined $first && $first ne '';
    return join(' ', map { /(\p{L})/ ? "$1." : () } split /[\s.]+/, $first);
}


# Check the errors for bad parameters.

subtest 'bad parameters' => sub {
    
    my @cases = ( [ "refs/list.json", '400', qr{must specify|all_records}i, "no selector" ],
		  [ "refs/list.json?ref_author=$AUTHOR&foo=bar", '400', qr{parameter 'foo'}i,
		    "unknown parameter" ],
		  [ "refs/list.json?ref_author=$AUTHOR&ref_pubyr=abc", '400', qr{ref_pubyr}i,
		    "bad year" ],
		  [ "refs/list.json?ref_author=$AUTHOR&order=foo", '400', qr{order}i, "bad order" ],
		  [ "refs/list.json?ref_match=123", '400', qr{ref_match|letter}i, "match with no letter" ],
		  [ "refs/single.json", '400', qr{identifier|id}i, "no identifier" ],
		  [ "refs/single.json?id=999999999", '404', undef, "unknown reference" ] );
    
    foreach my $c ( @cases )
    {
	my ($url, $code, $error, $label) = @$c;
	
	$T->fetch_nocheck("/$url", $label);
	
	$T->ok_response_code($code, "$label gets a $code response");
	$T->ok_error_like($error, "$label gets the proper error") if $error;
    }
};


# Check that a selection with no references gives none, rather than an error.

subtest 'empty result' => sub {
    
    my @r = fetch_any("/refs/list.json?ref_author=Foobarbazia", "empty");
    
    is( scalar(@r), 0, "an author with no references gives none" );
    $T->ok_response_code('200', "and a 200 response");
};


# Check that the editors of references are output in RIS. [Added by Claude under the
# guidance of Michael McClennen: the RIS format read 'r_editors', while the queries call
# them 'r_editor', so the editors were left out.]

subtest 'ris editors' => sub {
    
    my $url = "refs/list.%s?ref_author=Werdelin&ref_pubyr=2010";
    
    my @r = $T->fetch_records("/" . sprintf($url, 'json'), "json");
    
    ok( grep( { $_->{eds} } @r ), "json: some references have editors" ) || return;
    
    my $response = $T->fetch_url("/" . sprintf($url, 'ris'), "ris");
    my $body = $response ? $response->decoded_content : '';
    
    ok( $body =~ /^A2  - /m, "ris: the editors are given" );
};

