# -*- mode: cperl -*-
#
# PBDB 1.2
# --------
#
# The purpose of this file is to test the operations /data1.2/colls/summary and
# occs/geosum, which summarize the selected collections and occurrences by geographic
# cluster, and occs/prevalence, which reports the most prevalent taxa among them.
#
# Added by Claude under the guidance of Michael McClennen, to replace
# pb2-21-occs-summary.t.
#
# These tests run against the live data, so they check that the counts agree with those
# of colls/list and occs/list rather than checking exact counts. Each subtest fetches
# everything it needs, and does not depend on the others.

use strict;

use feature 'unicode_strings';

use Test::More tests => 14;

use lib qw(lib ../lib t);

use Tester;
use CoreFunction qw(connectDB);
use TableDefs qw(%TABLE);
use CoreTableDefs;


# Use the following values in the tests. If these ever become unsuitable, they can be
# replaced with other values here.

my $TAXON = 'Reptilia';			# a large taxon
my $FAMILY = 'Canidae';			# a family
my $INTERVAL = 'Maastrichtian';		# an interval
my $COUNTRY = 'FR';			# a country, near the borders of several others
my $CONTINENT = 'EUR';			# its continent

# The parameters with which the counts are checked. These include each kind of filter:
# all collections, an interval, age bounds, a range of intervals, the time rules, a
# country, a continent with a country excluded, a taxon, a combination of these, a
# stratigraphic unit, and an occurrence filter.

my @COUNT_PARAMS = ( "all_records", "interval=$INTERVAL", "max_ma=10&min_ma=5",
		     "interval=Jurassic,Cretaceous", "interval=Jurassic&timerule=contain",
		     "interval=Jurassic&timerule=overlap", "cc=$COUNTRY",
		     "continent=$CONTINENT&cc=^$COUNTRY", "base_name=$FAMILY",
		     "base_name=Dinosauria&cc=US&interval=Cretaceous", "strat=Morrison",
		     "base_name=$TAXON&idqual=new" );

# Start by creating an instance of the Tester class, with which to conduct the
# following tests.

my $T = Tester->new({ prefix => 'data1.2' });

# The cluster levels are those of the server's configuration (the setting 'bins' in
# config.yml), from the coarsest to the finest. The tests use the coarsest, and the next
# one if there is more than one.

my @LEVELS = map { $_->{lvl} } $T->fetch_records("/config.json?show=clusters", "cluster levels");

BAIL_OUT("could not get the cluster levels") unless @LEVELS;

my $TOP = $LEVELS[0];
my $MID = $LEVELS[1] // $LEVELS[0];

# Make sure that the test server is using the real session data, so that a login session
# from the database is recognized. A server that is not in test mode always uses it.

my $test_mode = $T->test_mode_nocheck('session_data', 'disable');

BAIL_OUT("could not deselect test session data")
    unless $test_mode || $T->has_error_like(qr{not in test mode});


# Return the number of records that the specified list operation reports with
# 'rowcount', without fetching them.

sub list_count {
    
    my ($url, $label) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    $T->fetch_records("$url&rowcount&limit=0", $label, { no_records_ok => 1 });
    
    return $T->get_meta('last', 'records_found');
}


# Return the sum of the specified field over a list of records.

sub total {
    
    my ($field, @records) = @_;
    
    my $sum = 0;
    $sum += $_->{$field} // 0 foreach @records;
    
    return $sum;
}


# Check the output formats. The text formats must give the same records, and the same
# values as JSON with the same vocabulary.

subtest 'formats' => sub {
    
    my $url = "occs/geosum.%s?base_name=$FAMILY&level=$MID&show=ext,time,bin";
    
    my @txt = $T->fetch_records("/" . sprintf($url, 'txt'), "txt");
    
    return unless @txt;
    
    my @csv = $T->fetch_records("/" . sprintf($url, 'csv'), "csv");
    my @tsv = $T->fetch_records("/" . sprintf($url, 'tsv'), "tsv");
    my @json = $T->fetch_records("/" . sprintf($url, 'json') . "&vocab=pbdb", "json vocab=pbdb");
    
    is_deeply( \@csv, \@txt, "csv gives the same records as txt" );
    is_deeply( \@tsv, \@txt, "tsv gives the same records as txt" );
    
    # JSON leaves out empty fields, which the text formats include, and gives numbers
    # with their own precision.
    
    my @txt_values = map { my $r = $_; +{ map { $_ => $r->{$_} } grep { $r->{$_} ne '' }
					    keys %$r } } @txt;
    
    is( scalar(@json), scalar(@txt), "json gives the same number of records" );
    is_deeply( [ map { $_->{bin_id} } @json ], [ map { $_->{bin_id} } @txt_values ],
	       "and the same clusters" );
    is_deeply( [ map { $_->{n_occs} } @json ], [ map { $_->{n_occs} } @txt_values ],
	       "with the same counts" );
};


# Check that the counts of collections and occurrences add up to the numbers that
# colls/list and occs/list select with the same parameters, at each level. The counts
# ignored the interval when a collection filter was also given, the time rule, the
# intervals of a range after the first, and age bounds; and they counted the collections
# that are not public, and those in the whole clusters that overlap a country.

subtest 'counts' => sub {
    
    foreach my $params ( @COUNT_PARAMS )
    {
	my $colls = list_count("/colls/list.json?$params", "colls/list $params");
	my $occs = list_count("/occs/list.json?$params", "occs/list $params");
	
	foreach my $level ( @LEVELS )
	{
	    my @s = $T->fetch_records("/occs/geosum.json?$params&level=$level",
				      "geosum $params level $level");
	    
	    is( total('nco', @s), $colls,
		"level $level with $params counts the collections of colls/list" );
	    is( total('noc', @s), $occs,
		"level $level with $params counts the occurrences of occs/list" );
	}
    }
    
    # colls/summary is the same operation.
    
    my @g = $T->fetch_records("/occs/geosum.json?base_name=$FAMILY&level=$MID", "occs/geosum");
    my @c = $T->fetch_records("/colls/summary.json?base_name=$FAMILY&level=$MID", "colls/summary");
    
    is_deeply( \@c, \@g, "colls/summary gives the same as occs/geosum" );
};


# Check the counts of the individual clusters. Each one must count the collections of
# colls/list in that cluster.

subtest 'cluster counts' => sub {
    
    foreach my $params ( "interval=$INTERVAL", "cc=$COUNTRY", "base_name=$FAMILY" )
    {
	my @s = $T->fetch_records("/occs/geosum.json?$params&level=$TOP", "geosum $params");
	my @colls = $T->fetch_records("/colls/list.json?$params&show=bin", "colls/list $params");
	
	my %count;
	$count{$_->{lv1}}++ foreach @colls;
	
	my @wrong = grep { ($count{$_->{oid}} // 0) != $_->{nco} } @s;
	
	ok( @s && ! @wrong, "each cluster with $params counts its collections" ) ||
	    diag("    " . scalar(@wrong) . " do not, for example '$wrong[0]{oid}' with " .
		 "$wrong[0]{nco} instead of " . ($count{$wrong[0]{oid}} // 0));
	is( scalar(@s), scalar(keys %count), "and there is a cluster for each one with any" );
    }
};


# Check that the clusters of each level are contained in those of the level above, and
# that their counts add up to those of the containing cluster.

subtest 'levels' => sub {
    
    my %s;
    
    foreach my $level ( @LEVELS )
    {
	$s{$level} = [ $T->fetch_records("/occs/geosum.json?base_name=$TAXON&level=$level&show=bin",
					 "level $level") ];
    }
    
    foreach my $i ( 1..$#LEVELS )
    {
	my ($level, $upper_level) = ($LEVELS[$i], $LEVELS[$i-1]);
	my $above = "lv$upper_level";
	my %upper = map { $_->{oid} => $_->{nco} } @{$s{$upper_level}};
	my %sum;
	
	$sum{$_->{$above}} += $_->{nco} foreach @{$s{$level}};
	
	my @wrong = grep { ($sum{$_} // 0) != $upper{$_} } keys %upper;
	
	ok( ! grep( { ! $upper{$_->{$above}} } @{$s{$level}} ),
	    "every cluster of level $level is in one of level $upper_level" );
	ok( ! @wrong, "and their counts add up to those of the clusters of level $upper_level" ) ||
	    diag("    " . scalar(@wrong) . " do not, for example '$wrong[0]'");
    }
    
    # With all_records, the number of clusters at each level is the one that the
    # configuration reports.
    
    my %clusters = map { $_->{lvl} => $_->{cnt} } $T->fetch_records("/config.json?show=clusters",
								  "cluster levels");
    
    foreach my $level ( @LEVELS )
    {
	list_count("/occs/geosum.json?all_records&level=$level", "all_records level $level");
	
	is( $T->get_meta('last', 'records_found'), $clusters{$level},
	    "level $level has the number of clusters the configuration reports" );
    }
};


# Check the blocks 'ext' and 'time'. The extent of each cluster must contain its center,
# and the containing interval must contain the ages of its collections.

subtest 'ext and time' => sub {
    
    my @s = $T->fetch_records("/occs/geosum.json?base_name=$FAMILY&level=$MID&show=ext,time",
			      "ext,time");
    
    return unless @s;
    
    ok( ! grep( { ! ( $_->{lx1} <= $_->{lng} + 1e-5 && $_->{lng} <= $_->{lx2} + 1e-5 &&
		      $_->{ly1} <= $_->{lat} + 1e-5 && $_->{lat} <= $_->{ly2} + 1e-5 ) } @s ),
	"the extent of each cluster contains its center" );
    
    # Every cluster had a containing interval only once the table interval_map was
    # rebuilt for the current time scale.
    
    ok( ! grep( { ! $_->{cxi} } @s ), "every cluster has a containing interval" );
    
    # Check the clusters with the most collections.
    
    foreach my $r ( (sort { $b->{nco} <=> $a->{nco} } @s)[0..2] )
    {
	my ($interval) = $T->fetch_records("/intervals/single.json?id=$r->{cxi}", "interval");
	my @colls = $T->fetch_records("/colls/list.json?base_name=$FAMILY&clust_id=$r->{oid}",
				      "collections of $r->{oid}");
	
	ok( @colls && ! grep( { $_->{eag} > $interval->{eag} + 1e-6 ||
				    $_->{lag} < $interval->{lag} - 1e-6 } @colls ),
	    "the interval of $r->{oid} contains the ages of its collections" );
    }
};


# Check the bounding box parameters. The clusters whose centers are within the box are
# selected.

subtest 'bounding box' => sub {
    
    my ($x1, $x2, $y1, $y2) = (-120, -100, 30, 50);
    
    my @s = $T->fetch_records("/occs/geosum.json?base_name=$TAXON&level=$MID" .
			      "&lngmin=$x1&lngmax=$x2&latmin=$y1&latmax=$y2", "bounding box");
    my @all = $T->fetch_records("/occs/geosum.json?base_name=$TAXON&level=$MID", "all");
    
    return unless @s;
    
    my @inside = grep { $_->{lng} >= $x1 && $_->{lng} <= $x2 &&
			    $_->{lat} >= $y1 && $_->{lat} <= $y2 } @all;
    
    is_deeply( [ map { $_->{oid} } @s ], [ map { $_->{oid} } @inside ],
	       "the clusters whose centers are within the box are selected" );
};


# Check the time rules: 'contain' selects fewer collections than 'major', which selects
# fewer than 'overlap'.

subtest 'timerule' => sub {
    
    my %n;
    
    foreach my $rule ( qw(contain major overlap) )
    {
	my @s = $T->fetch_records("/occs/geosum.json?base_name=$TAXON&interval=$INTERVAL" .
				  "&timerule=$rule&level=$TOP", "timerule=$rule");
	
	$n{$rule} = total('nco', @s);
	
	is( $n{$rule}, list_count("/colls/list.json?base_name=$TAXON&interval=$INTERVAL" .
				  "&timerule=$rule", "colls/list timerule=$rule"),
	    "timerule=$rule counts the collections of colls/list" );
    }
    
    cmp_ok( $n{contain}, '<=', $n{major}, "contain selects no more than major" );
    cmp_ok( $n{major}, '<=', $n{overlap}, "major selects no more than overlap" );
};


# Check occs/prevalence. No taxon may be reported with more occurrences than occs/list
# selects for it. With a continent, the clusters that overlap it were counted, and then
# the collections instead of the occurrences; age bounds were ignored.

subtest 'occs/prevalence' => sub {
    
    foreach my $params ( "continent=ASI&interval=Jurassic", "cc=$COUNTRY", "interval=$INTERVAL",
			 "max_ma=10&min_ma=5" )
    {
	my @p = $T->fetch_records("/occs/prevalence.json?$params&limit=10", "prevalence $params");
	
	ok( @p, "$params gives some taxa" ) || next;
	
	my @too_many;
	
	foreach my $r ( @p[0..3] )
	{
	    my $count = list_count("/occs/list.json?base_id=$r->{oid}&$params", "occs of $r->{nam}");
	    push @too_many, "$r->{nam} ($r->{noc} > $count)" if $r->{noc} > $count;
	}
	
	ok( ! @too_many, "with $params, no taxon has more occurrences than occs/list selects" ) ||
	    diag("    for example $too_many[0]");
    }
};


# Check the parameter 'private' without a login. It gets a warning, and the same counts
# as without it. They ignored the ages, and left out the collections whose release date
# had passed.

subtest 'private without a login' => sub {
    
    foreach my $params ( "interval=$INTERVAL", "max_ma=10&min_ma=5", "cc=$COUNTRY&interval=Jurassic",
			 "all_records" )
    {
	my @p = $T->fetch_records("/occs/geosum.json?$params&level=$TOP&private", "private $params");
	
	$T->ok_warning_like(qr{W_NOT_AUTHENTICATED}, "with $params it gets a warning");
	
	my @s = $T->fetch_records("/occs/geosum.json?$params&level=$TOP", "public $params");
	
	is( total('nco', @p), total('nco', @s), "and counts the same collections" );
	is( total('noc', @p), total('noc', @s), "and the same occurrences" );
    }
};


# Check the parameter 'private' with a login. The counts must be those of colls/list and
# occs/list with the same login. They ignored the ages. The session is the most recently
# used active one of a database contributor in the table session_data, preferring a
# superuser, who can see every collection.

subtest 'private with a login' => sub {
    
    my $dbh = connectDB('config.yml');
    
    my ($session_id) = $dbh->selectrow_array("
	SELECT session_id FROM $TABLE{SESSION_DATA}
	WHERE authorizer_no > 0 and
	    (expire_days is null or expire_days = 0 or
	     timestampdiff(day, record_date, now()) < expire_days)
	ORDER BY superuser desc, record_date desc LIMIT 1");
    
    SKIP: {
	skip "there is no active login session of a database contributor", 1 unless $session_id;
	
	$T->set_cookie('session_id', $session_id);
	
	foreach my $params ( "all_records", "interval=$INTERVAL", "max_ma=10&min_ma=5",
			     "cc=$COUNTRY&interval=Jurassic", "interval=Jurassic&timerule=overlap" )
	{
	    my @p = $T->fetch_records("/occs/geosum.json?$params&level=$TOP&private",
				      "private $params");
	    
	    ok( ! $T->get_warnings, "with $params there is no warning" ) ||
		diag("    " . join('; ', $T->get_warnings));
	    
	    is( total('nco', @p), list_count("/colls/list.json?$params&private", "colls/list"),
		"with $params it counts the collections of colls/list" );
	    is( total('noc', @p), list_count("/occs/list.json?$params&private", "occs/list"),
		"and the occurrences of occs/list" );
	}
	
	$T->set_cookie('session_id', '');
    }
};


# Check limit, offset, and rowcount.

subtest 'limit, offset, count' => sub {
    
    my @all = $T->fetch_records("/occs/geosum.json?base_name=$TAXON&level=$MID", "all");
    my @r = $T->fetch_records("/occs/geosum.json?base_name=$TAXON&level=$MID&limit=10&offset=5" .
			      "&rowcount", "limit and offset");
    
    is_deeply( [ map { $_->{oid} } @r ], [ map { $_->{oid} } @all[5..14] ],
	       "limit and offset select the proper clusters" );
    is( $T->get_meta('last', 'records_found'), scalar(@all), "rowcount gives the number of clusters" );
};


# Check the errors for bad parameters.

subtest 'bad parameters' => sub {
    
    my @cases = ( [ "level=$TOP", qr{must specify}i, "no selector" ],
		  [ "base_name=$FAMILY&level=" . ($LEVELS[-1] + 1),
		    qr{maximum value is $LEVELS[-1]}i, "level too high" ],
		  [ "base_name=$FAMILY&level=$TOP&foo=bar", qr{parameter 'foo'}i, "unknown parameter" ],
		  [ "base_name=$FAMILY&level=$TOP&timerule=foo", qr{timerule}i, "bad timerule" ] );
    
    foreach my $c ( @cases )
    {
	my ($params, $error, $label) = @$c;
	
	$T->fetch_nocheck("/occs/geosum.json?$params", $label);
	
	$T->ok_response_code('400', "$label gets a 400 response");
	$T->ok_error_like($error, "$label gets the proper error");
    }
};
