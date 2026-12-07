# -*- mode: cperl -*-
#
# PBDB 1.2
# --------
#
# The purpose of this file is to test the operations /data1.2/colls/single, colls/list,
# colls/byref, colls/matchlocal, and colls/refs, which return fossil collections and their
# references: their selection by identifier, taxonomy, age, geography, stratigraphy, name,
# and metadata, the people who entered them, the output formats and blocks, the ordering,
# and the special parameters that page and count the results.
#
# Added by Claude under the guidance of Michael McClennen.
#
# These tests run against the live data, so they check that the results are consistent
# with each other and with occs/list rather than checking exact counts. Each subtest
# fetches everything it needs, and does not depend on the others.

use strict;

use feature 'unicode_strings';
use feature 'fc';

use Test::More tests => 20;

use lib qw(lib ../lib t);

use Tester;
use Unicode::Normalize qw(NFD);


# Use the following taxa and other values in the tests. If these ever become unsuitable,
# they can be replaced with other values here.

my $FAMILY = 'Canidae';			# a family found in many collections
my $GENUS = 'Canis';			# a genus in it
my $INTERVAL = 'Miocene';		# an interval in which many of $FAMILY occur
my $FORMATION = 'Brule';		# a formation in which many of $FAMILY occur
my $CONTAINER = 'col:17886';		# a collection of $FAMILY that contains others
my $CONTAINED = 'col:167861';		# one of the collections it contains
my $MSLINK_COLL = 'col:269204';		# a collection linked to a Macrostrat unit
my $SECREF_COLL = 'col:11803';		# a collection with secondary references
my $METADATA = 'museum';		# a metadata field entered for many collections

# For each output block, a field that it adds to at least one of the collections of
# $FAMILY in JSON output. The block 'rem' is deprecated and adds nothing, and 'mslink' is
# checked with $MSLINK_COLL.

my %BLOCK_FIELD = ( loc => 'cc2', locext => 'latd', bin => 'lv1', paleoloc => 'pla',
		    prot => 'ptd', time => 'cxi', timebins => 'tbl', timecompare => 'tbb',
		    ages => 'agb', strat => 'smb', stratext => 'scm', lith => 'lt1',
		    lithext => 'la1', env => 'env', geo => 'gcm', ctaph => 'tpf', comps => 'cpf',
		    methods => 'ccu', resgroup => 'rgp', ref => 'ref', refattr => 'aut',
		    secref => 'rfs', container => 'ctcc', ent => 'ati', entname => 'ath',
		    crmod => 'dcr', full => 'ccs' );

# For each value of the parameter 'order', a function that returns the value by which
# the collections are ordered, whether it is compared as a number, and the default
# direction. 'max_ma' and 'min_ma' are the same as 'earlyage' and 'lateage'.

my %ORDER = ( id => [ sub { $_[0]{oid} =~ /(\d+)/ ? $1 : undef }, 1, 'asc' ],
	      ref => [ sub { ($_[0]{rid} // '') =~ /(\d+)/ ? $1 : undef }, 1, 'asc' ],
	      earlyage => [ sub { $_[0]{eag} }, 1, 'desc' ],
	      lateage => [ sub { $_[0]{lag} }, 1, 'desc' ],
	      max_ma => [ sub { $_[0]{eag} }, 1, 'desc' ],
	      min_ma => [ sub { $_[0]{lag} }, 1, 'desc' ],
	      agespread => [ sub { $_[0]{eag} - $_[0]{lag} }, 1, 'asc' ],
	      occs => [ sub { $_[0]{noc} }, 1, 'desc' ],
	      created => [ sub { $_[0]{dcr} }, 0, 'desc' ],
	      modified => [ sub { $_[0]{dmd} }, 0, 'desc' ] );

# The values of 'order' that sort by text whose order the database collation decides,
# and the field that holds the value. For these, the test checks that equal values are
# together and that '.desc' reverses '.asc'. The order 'country' sorts by the name of
# the country, which is not in the output, so the field is its code.

my %GROUP_ORDER = ( name => 'nam', formation => 'sfm', stratgroup => 'sgr', member => 'smb',
		    country => 'cc2' );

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


# Return the number in an identifier such as 'col:1234'.

sub id_num {
    
    my ($id) = @_;
    
    return ($id // '') =~ /(\d+)/ ? $1 : undef;
}


# Return a list with each value once, in the order of first appearance.

sub uniq {
    
    my %seen;
    
    return grep { ! $seen{$_}++ } @_;
}


# Check that every value in the first list is also in the second list. If not, report how
# many were not found, and the first one.

sub subset_ok {
    
    my ($sub, $super, $message) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    my %super = map { $_ => 1 } @$super;
    my @missing = grep { ! $super{$_} } @$sub;
    
    ok( ! @missing, $message ) ||
	diag("    " . scalar(@missing) . " of " . scalar(@$sub) . " not found, " .
	     "for example '$missing[0]'");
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


# Check that collections with the same value of the key are in order of identifier. Every
# order is followed by the collection identifier, so that 'limit' and 'offset' page
# through the same list.

sub ties_ok {
    
    my ($records, $key, $message) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    my @wrong = grep { $key->($records->[$_]) eq $key->($records->[$_-1]) &&
			   id_num($records->[$_]{oid}) < id_num($records->[$_-1]{oid}) }
	1..$#$records;
    
    ok( ! @wrong, $message ) ||
	diag("    out of order at '$records->[$wrong[0]]{oid}'");
}


# Return a string with case, accents, and trailing spaces removed, so that values can be
# compared the way the database collation compares them.

sub fold {
    
    my $s = NFD(shift // '');
    $s =~ s/\pM//g;
    $s =~ s/\s+$//;
    
    return fc $s;
}


# Return the records fetched by the specified URL, allowing an empty result.

sub fetch_any {
    
    my ($url, $label) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    return $T->fetch_records($url, $label, { no_records_ok => 1 });
}


# Check the output formats. The text formats must give the same records, and the same
# values as JSON with the same vocabulary. With 'show=full', no field may appear twice:
# the country code, the formation, and (with 'strat' too) the group did.

subtest 'formats' => sub {
    
    my $url = "colls/list.%s?base_name=$GENUS&show=loc,strat,ref";
    
    my @txt = $T->fetch_records("/" . sprintf($url, 'txt'), "txt");
    
    return unless @txt;
    
    my @csv = $T->fetch_records("/" . sprintf($url, 'csv'), "csv");
    my @tsv = $T->fetch_records("/" . sprintf($url, 'tsv'), "tsv");
    my @json = $T->fetch_records("/" . sprintf($url, 'json') . "&vocab=pbdb", "json vocab=pbdb");
    
    is_deeply( \@csv, \@txt, "csv gives the same records as txt" );
    is_deeply( \@tsv, \@txt, "tsv gives the same records as txt" );
    
    # JSON leaves out empty fields, which the text formats include. The text formats
    # write line breaks as '\r' and '\n', so that each record is on one line. A record
    # whose field began with a quote and had a line break was split in tsv. JSON writes
    # coordinates as numbers, without the trailing zeros, so numbers are compared as
    # numbers.
    
    my $num = qr{^-?\d+[.]\d+$};
    
    my @txt_values = map { my $r = $_; +{ map { $_ => ($r->{$_} =~ $num ? $r->{$_} + 0 : $r->{$_}) }
					    grep { $r->{$_} ne '' } keys %$r } } @txt;
    
    foreach my $r ( @json )
    {
	s/\r/\\r/g, s/\n/\\n/g foreach values %$r;
	$_ = $_ + 0 foreach grep { $_ =~ $num } values %$r;
    }
    
    is_deeply( \@json, \@txt_values, "json vocab=pbdb gives the same values as txt" );
    
    foreach my $op ( "colls/list.txt?base_name=$GENUS&show=full,strat,loc,prot&limit=1",
		     "colls/matchlocal.txt?base_name=$GENUS&show=loc,entname&limit=1" )
    {
	my $response = $T->fetch_url("/$op", "header of $op");
	my ($header) = split /\r?\n/, ($response ? $response->decoded_content : '');
	my %count;
	$count{$_}++ foreach split /,/, ($header // '');
	my @twice = grep { $count{$_} > 1 } sort keys %count;
	
	ok( $header && ! @twice, "$op gives each field once" ) ||
	    diag("    twice: @twice");
    }
};


# Check colls/single and the selection of collections by identifier. occ_id selects the
# collections of those occurrences.

subtest 'single and list by identifier' => sub {
    
    my @list = $T->fetch_records("/colls/list.json?base_name=$GENUS&show=loc,strat",
				 "list by base_name");
    
    return unless @list > 5;
    
    my @some = @list[0..4];
    my $ids = join(',', record_ids(@some));
    my $numeric = join(',', map { id_num($_->{oid}) } @some);
    
    # Without a taxonomic parameter, the number of occurrences is that of all the
    # occurrences in each collection, so it is left out of the comparison.
    
    my @r = $T->fetch_records("/colls/list.json?coll_id=$ids&show=loc,strat", "coll_id");
    my @no_count = map { my %r = %$_; delete $r{noc}; \%r } @r;
    
    is_deeply( \@no_count, [ map { my %r = %$_; delete $r{noc}; \%r } @some ],
	       "coll_id gives those collections, with the same values" );
    
    my @n = $T->fetch_records("/colls/list.json?id=$numeric&show=loc,strat", "numeric id");
    
    is_deeply( [ record_ids(@n) ], [ record_ids(@some) ], "numeric identifiers give the same" );
    
    my ($single) = $T->fetch_records("/colls/single.json?id=$some[0]{oid}&show=loc,strat",
				     "colls/single");
    
    is_deeply( $single, $r[0], "colls/single gives the same values as colls/list" );
    
    my @occs = $T->fetch_records("/occs/list.json?base_name=$GENUS&limit=20", "occurrences");
    my $occ_ids = join(',', map { $_->{oid} } @occs);
    
    my @by_occ = $T->fetch_records("/colls/list.json?occ_id=$occ_ids", "occ_id");
    
    same_set_ok( [ record_ids(@by_occ) ], [ map { $_->{cid} } @occs ],
		 "occ_id gives the collections of those occurrences" );
};


# Check that the taxonomic parameters select the collections of the occurrences that
# occs/list selects with them, and that the number of occurrences of each collection is
# the number that occs/list gives.

subtest 'taxonomy' => sub {
    
    foreach my $params ( "base_name=$FAMILY", "base_name=$FAMILY&idreso=species",
			 "base_name=$FAMILY&taxon_status=valid", "base_name=$FAMILY&idqual=certain",
			 "base_name=$FAMILY&extant=no", "base_name=$FAMILY&idtype=all",
			 "base_name=$FAMILY&immediate", "taxon_name=$GENUS",
			 "match_name=$GENUS%" )
    {
	my @colls = $T->fetch_records("/colls/list.json?$params", "colls $params");
	my @occs = $T->fetch_records("/occs/list.json?$params", "occs $params");
	
	same_set_ok( [ record_ids(@colls) ], [ uniq(map { $_->{cid} } @occs) ],
		     "$params selects the collections of the occurrences occs/list selects" );
    }
    
    my @colls = $T->fetch_records("/colls/list.json?base_name=$GENUS", "colls base_name");
    my @occs = $T->fetch_records("/occs/list.json?base_name=$GENUS", "occs base_name");
    
    my %count;
    $count{$_->{cid}}++ foreach @occs;
    
    all_ok( \@colls, sub { $_[0]{noc} == $count{$_[0]{oid}} },
	    "the number of occurrences of each collection is that of occs/list" );
    
    my ($taxon) = $T->fetch_records("/taxa/single.json?name=$GENUS", "taxon");
    my @by_id = $T->fetch_records("/colls/list.json?base_id=$taxon->{oid}", "base_id");
    
    same_set_ok( [ record_ids(@by_id) ], [ record_ids(@colls) ], "base_id gives the same" );
};


# Check the selection by age, and the time rules.

subtest 'ages and timerule' => sub {
    
    my ($interval) = $T->fetch_records("/intervals/single.json?name=$INTERVAL", "interval");
    
    return unless $interval;
    
    my ($early, $late) = ($interval->{eag}, $interval->{lag});
    
    my @name = $T->fetch_records("/colls/list.json?base_name=$FAMILY&interval=$INTERVAL",
				 "interval");
    my @ages = $T->fetch_records("/colls/list.json?base_name=$FAMILY&max_ma=$early&min_ma=$late",
				 "max_ma and min_ma");
    my @id = $T->fetch_records("/colls/list.json?base_name=$FAMILY&interval_id=$interval->{oid}",
			       "interval_id");
    
    same_set_ok( [ record_ids(@ages) ], [ record_ids(@name) ],
		 "the ages of the interval give the same as its name" );
    same_set_ok( [ record_ids(@id) ], [ record_ids(@name) ], "interval_id gives the same" );
    
    my %r;
    
    foreach my $rule ( qw(contain major buffer overlap) )
    {
	$r{$rule} = [ $T->fetch_records("/colls/list.json?base_name=$FAMILY&interval=$INTERVAL" .
					"&timerule=$rule", "timerule=$rule") ];
    }
    
    same_set_ok( [ record_ids(@{$r{major}}) ], [ record_ids(@name) ], "the default is major" );
    subset_ok( [ record_ids(@{$r{contain}}) ], [ record_ids(@{$r{major}}) ],
	       "contain is a subset of major" );
    subset_ok( [ record_ids(@{$r{major}}) ], [ record_ids(@{$r{overlap}}) ],
	       "major is a subset of overlap" );
    subset_ok( [ record_ids(@{$r{buffer}}) ], [ record_ids(@{$r{overlap}}) ],
	       "buffer is a subset of overlap" );
    all_ok( $r{contain}, sub { $_[0]{eag} <= $early && $_[0]{lag} >= $late },
	    "every one of contain is within the interval" );
    all_ok( $r{overlap}, sub { $_[0]{eag} > $late && $_[0]{lag} < $early },
	    "every one of overlap overlaps the interval" );
    all_ok( $r{major}, sub { my $overlap = ($early < $_[0]{eag} ? $early : $_[0]{eag}) -
				 ($late > $_[0]{lag} ? $late : $_[0]{lag});
			     $overlap >= ($_[0]{eag} - $_[0]{lag}) / 2 - 1e-6 },
	    "at least half of the range of every one of major is in the interval" );
};


# Check the selection by geography: country, continent, and bounding box.

subtest 'geography' => sub {
    
    my @all = $T->fetch_records("/colls/list.json?base_name=$FAMILY&show=loc", "all");
    
    return unless @all;
    
    my %by_cc;
    push @{$by_cc{$_->{cc2}}}, $_->{oid} foreach @all;
    
    my @fr = $T->fetch_records("/colls/list.json?base_name=$FAMILY&cc=FR", "cc=FR");
    my @it = $T->fetch_records("/colls/list.json?base_name=$FAMILY&cc=IT", "cc=IT");
    my @both = $T->fetch_records("/colls/list.json?base_name=$FAMILY&cc=FR,IT", "cc=FR,IT");
    my @not = $T->fetch_records("/colls/list.json?base_name=$FAMILY&cc=!FR", "cc=!FR");
    
    same_set_ok( [ record_ids(@fr) ], $by_cc{FR}, "cc=FR gives the collections in France" );
    same_set_ok( [ record_ids(@both) ], [ record_ids(@fr, @it) ],
		 "cc=FR,IT gives those in France and Italy" );
    divides_ok( [ record_ids(@fr) ], [ record_ids(@not) ], [ record_ids(@all) ],
		"cc=FR and cc=!FR make up all" );
    
    my @eur = $T->fetch_records("/colls/list.json?base_name=$FAMILY&continent=EUR", "continent");
    
    subset_ok( [ record_ids(@fr, @it) ], [ record_ids(@eur) ],
	       "continent=EUR includes the collections in France and Italy" );
    
    my ($lngmin, $lngmax, $latmin, $latmax) = (-110, -95, 35, 50);
    
    my @box = $T->fetch_records("/colls/list.json?base_name=$FAMILY&lngmin=$lngmin" .
				"&lngmax=$lngmax&latmin=$latmin&latmax=$latmax", "bounding box");
    
    same_set_ok( [ record_ids(@box) ],
		 [ record_ids(grep { $_->{lng} >= $lngmin && $_->{lng} <= $lngmax &&
					 $_->{lat} >= $latmin && $_->{lat} <= $latmax } @all) ],
		 "the bounding box gives the collections in it" );
    
    # The default order is by identifier. With a bounding box, it depended on the query
    # plan.
    
    is_deeply( [ map { id_num($_) } record_ids(@box) ],
	       [ sort { $a <=> $b } map { id_num($_) } record_ids(@box) ],
	       "and they are in order of identifier" );
};


# Check the selection by stratigraphy, lithology, and environment.

subtest 'stratigraphy and environment' => sub {
    
    my @all = $T->fetch_records("/colls/list.json?base_name=$FAMILY&show=strat,lith,env",
				"all");
    
    return unless @all;
    
    my @formation = $T->fetch_records("/colls/list.json?base_name=$FAMILY&formation=$FORMATION" .
				      "&show=strat", "formation");
    my @strat = $T->fetch_records("/colls/list.json?base_name=$FAMILY&strat=$FORMATION",
				  "strat");
    
    same_set_ok( [ record_ids(@formation) ],
		 [ record_ids(grep { fold($_->{sfm}) eq fold($FORMATION) } @all) ],
		 "formation gives the collections in that formation" );
    subset_ok( [ record_ids(@formation) ], [ record_ids(@strat) ],
	       "strat includes the collections in that formation" );
    
    my @terr = $T->fetch_records("/colls/list.json?base_name=$FAMILY&envtype=terrestrial",
				 "envtype=terrestrial");
    my @marine = fetch_any("/colls/list.json?base_name=$FAMILY&envtype=marine",
			   "envtype=marine");
    
    ok( ! grep( { my $id = $_; grep { $_ eq $id } record_ids(@marine) } record_ids(@terr) ),
	"envtype=terrestrial and envtype=marine do not overlap" );
    
    my @silic = $T->fetch_records("/colls/list.json?base_name=$FAMILY&lithology=siliciclastic" .
				  "&show=lith", "lithology");
    
    all_ok( \@silic, sub { ($_[0]{lt1} // '') . ($_[0]{lt2} // '') ne '' },
	    "lithology=siliciclastic gives collections with a lithology" );
};


# Check the selection by collection name and number, and by research group.

subtest 'name, range, and research group' => sub {
    
    my @all = $T->fetch_records("/colls/list.json?base_name=$FAMILY", "all");
    
    return unless @all;
    
    my @match = $T->fetch_records("/colls/list.json?base_name=$FAMILY&coll_match=%25Quarry%25",
				  "coll_match");
    my @re = $T->fetch_records("/colls/list.json?base_name=$FAMILY&coll_re=Quarry", "coll_re");
    
    same_set_ok( [ record_ids(@re) ], [ record_ids(@match) ],
		 "coll_re gives the same as coll_match with wildcards" );
    all_ok( \@match, sub { "$_[0]{nam} " . ($_[0]{aka} // '') =~ /quarry/i },
	    "every one has the pattern in its name" );
    
    my @nums = sort { $a <=> $b } map { id_num($_) } record_ids(@all);
    my ($lo, $hi) = @nums[int(@nums / 4), int(@nums / 2)];
    
    my @range = $T->fetch_records("/colls/list.json?base_name=$FAMILY&coll_range=$lo-$hi",
				  "coll_range");
    
    same_set_ok( [ record_ids(@range) ],
		 [ record_ids(grep { id_num($_->{oid}) >= $lo && id_num($_->{oid}) <= $hi } @all) ],
		 "coll_range gives the collections in the range" );
    
    my @group = $T->fetch_records("/colls/list.json?base_name=$FAMILY&research_group=vertebrate" .
				  "&show=resgroup", "research_group");
    
    all_ok( \@group, sub { ($_[0]{rgp} // '') =~ /vertebrate/ },
	    "research_group gives the collections of that group" );
};


# Check the parameter 'metadata'. A pattern and its negation must divide the
# collections. The negation left out the collections in which the field is empty.

subtest 'metadata' => sub {
    
    my @all = $T->fetch_records("/colls/list.json?base_name=$FAMILY", "all");
    
    return unless @all;
    
    my @ids = record_ids(@all);
    
    foreach my $op ( ':', '~' )
    {
	my $pattern = $op eq ':' ? 'UCMP' : '^[A-M]';
	
	my @yes = $T->fetch_records("/colls/list.json?base_name=$FAMILY" .
				    "&metadata=$METADATA$op$pattern", "metadata $op");
	my @no = $T->fetch_records("/colls/list.json?base_name=$FAMILY" .
				   "&metadata=$METADATA!$op$pattern", "metadata !$op");
	
	divides_ok( [ record_ids(@yes) ], [ record_ids(@no) ], \@ids,
		    "'$METADATA$op$pattern' and its negation make up all" );
    }
    
    my @any = $T->fetch_records("/colls/list.json?base_name=$FAMILY&metadata=$METADATA:%25",
				"metadata any");
    
    ok( @any < @all, "some of the collections have no value for '$METADATA'" );
};


# Check the date and person filters on the collection records, and those on the
# occurrence records, which must select the collections of the occurrences that occs/list
# selects with them.

subtest 'dates and people' => sub {
    
    my @all = $T->fetch_records("/colls/list.json?base_name=$FAMILY&show=ent,crmod", "all");
    
    return unless @all;
    
    my @ids = record_ids(@all);
    
    foreach my $f ( [ 'colls_created_before=2010', 'colls_created_after=2010' ],
		    [ 'colls_modified_before=2018', 'colls_modified_after=2018' ] )
    {
	my ($before, $after) = @$f;
	
	my @b = fetch_any("/colls/list.json?base_name=$FAMILY&$before", $before);
	my @a = fetch_any("/colls/list.json?base_name=$FAMILY&$after", $after);
	
	divides_ok( [ record_ids(@b) ], [ record_ids(@a) ], \@ids, "$before and $after make up all" );
    }
    
    all_ok( [ fetch_any("/colls/list.json?base_name=$FAMILY&colls_created_after=2010" .
			"&show=crmod", "created after") ], sub { $_[0]{dcr} ge '2010' },
	    "colls_created_after gives collections created after the date" );
    
    my %count;
    $count{$_->{ati}}++ foreach grep { $_->{ati} } @all;
    my ($person) = sort { $count{$b} <=> $count{$a} } keys %count;
    
    ok( $person, "found a person who authorized some of the collections" ) || return;
    
    my %r;
    
    foreach my $param ( qw(authorized entered modified touched authent) )
    {
	$r{$param} = [ fetch_any("/colls/list.json?base_name=$FAMILY&colls_${param}_by=$person",
				 "colls_${param}_by") ];
    }
    
    same_set_ok( [ record_ids(@{$r{authorized}}) ], [ record_ids(grep { $_->{ati} eq $person } @all) ],
		 "colls_authorized_by gives the collections authorized by that person" );
    same_set_ok( [ record_ids(@{$r{entered}}) ], [ record_ids(grep { $_->{eni} eq $person } @all) ],
		 "colls_entered_by gives the collections entered by that person" );
    same_set_ok( [ record_ids(@{$r{modified}}) ],
		 [ record_ids(grep { ($_->{mdi} // '') eq $person } @all) ],
		 "colls_modified_by gives the collections modified by that person" );
    same_set_ok( [ record_ids(@{$r{touched}}) ],
		 [ record_ids(@{$r{authorized}}, @{$r{entered}}, @{$r{modified}}) ],
		 "colls_touched_by gives the collections of all three" );
    same_set_ok( [ record_ids(@{$r{authent}}) ],
		 [ record_ids(@{$r{authorized}}, @{$r{entered}}) ],
		 "colls_authent_by gives the collections authorized or entered by that person" );
    
    # The occurrence filters apply to each identification, as for occs/list. They applied
    # to the occurrence records, which left out the collections whose occurrences were
    # reidentified in the given period.
    
    foreach my $params ( "occs_created_after=2015", "occs_modified_before=2010",
			 "occs_authorized_by=$person" )
    {
	my @colls = fetch_any("/colls/list.json?base_name=$FAMILY&$params", "colls $params");
	my @occs = fetch_any("/occs/list.json?base_name=$FAMILY&$params", "occs $params");
	
	same_set_ok( [ record_ids(@colls) ], [ uniq(map { $_->{cid} } @occs) ],
		     "$params selects the collections of the occurrences occs/list selects" );
    }
};


# Check the output blocks. With each block, the same collections must be returned, and
# the block must add its fields. With 'container' and 'full', every request got a 500
# response, unless 'rowcount' was given.

subtest 'output blocks' => sub {
    
    my @base = $T->fetch_records("/colls/list.json?base_name=$FAMILY", "base");
    
    return unless @base;
    
    my @ids = record_ids(@base);
    
    foreach my $block ( sort keys %BLOCK_FIELD )
    {
	my $field = $BLOCK_FIELD{$block};
	
	my @r = $T->fetch_records("/colls/list.json?base_name=$FAMILY&show=$block", "show=$block");
	
	same_set_ok( [ record_ids(@r) ], \@ids, "show=$block gives the same collections" );
	ok( grep( { defined $_->{$field} && $_->{$field} ne '' } @r ),
	    "show=$block adds the field '$field'" );
    }
    
    my ($ms) = $T->fetch_records("/colls/single.json?id=$MSLINK_COLL&show=mslink", "mslink");
    
    ok( $ms && $ms->{msc} && $ms->{msu}, "show=mslink adds the Macrostrat column and unit" );
    
    # The collections in a container, and the container of each.
    
    my ($container) = $T->fetch_records("/colls/single.json?id=$CONTAINER&show=container",
					"container");
    my ($contained) = $T->fetch_records("/colls/single.json?id=$CONTAINED&show=container",
					"contained");
    
    ok( ref $container->{ctcc} eq 'ARRAY' && grep( { $_->{cid} eq $CONTAINED } @{$container->{ctcc}} ),
	"show=container lists the collections it contains" );
    is( $contained->{ctno}, $CONTAINER, "the contained collection gives its container" );
    is( $contained->{ctnm}, $container->{nam}, "and its name" );
    
    # The secondary references include the primary one.
    
    my ($sec) = $T->fetch_records("/colls/single.json?id=$SECREF_COLL&show=secref", "secref");
    
    ok( ref $sec->{rfs} eq 'ARRAY' && @{$sec->{rfs}} > 1 && grep( { $_ eq $sec->{rid} } @{$sec->{rfs}} ),
	"show=secref lists the references, including the primary one" );
    
    # colls/single gives the same blocks.
    
    my $id = $base[0]{oid};
    my ($single) = $T->fetch_records("/colls/single.json?id=$id&show=full", "single full");
    my ($list) = $T->fetch_records("/colls/list.json?id=$id&show=full", "list full");
    
    is_deeply( $single, $list, "colls/single gives the same values as colls/list with show=full" );
};


# Check the parameter 'order'. Each value must order the collections by the
# corresponding field, in the default direction and with '.asc' and '.desc', with ties
# in order of identifier. The values 'max_ma' and 'min_ma' got a 400 response.

subtest 'order' => sub {
    
    foreach my $order ( sort keys %ORDER )
    {
	my ($key, $numeric, $default) = @{$ORDER{$order}};
	
	foreach my $suffix ( '', '.asc', '.desc' )
	{
	    my $dir = $suffix ? substr($suffix, 1) : $default;
	    
	    my @r = $T->fetch_records("/colls/list.json?base_name=$FAMILY&order=$order$suffix" .
				      "&show=crmod", "order=$order$suffix");
	    
	    my @values = map { $key->($_) } @r;
	    
	    my @wrong = grep {
		my $c = $numeric ? $values[$_] - $values[$_-1] : $values[$_] cmp $values[$_-1];
		$dir eq 'asc' ? $c < -1e-6 : $c > 1e-6 } 1..$#values;
	    
	    ok( @values > 1 && ! @wrong, "order=$order$suffix gives the collections in $dir order" ) ||
		diag("    out of order at position " . ($wrong[0] // '?'));
	    
	    ties_ok( \@r, sub { $key->($_[0]) // '' },
		     "order=$order$suffix gives equal values in order of identifier" )
		unless $order eq 'id';
	}
    }
    
    foreach my $order ( sort keys %GROUP_ORDER )
    {
	my $field = $GROUP_ORDER{$order};
	my %groups;
	
	foreach my $suffix ( '', '.asc', '.desc' )
	{
	    my @r = $T->fetch_records("/colls/list.json?base_name=$FAMILY&order=$order$suffix" .
				      "&show=loc,strat", "order=$order$suffix");
	    
	    my (@sequence, %seen, @split);
	    
	    foreach my $value ( map { fold($_->{$field}) } @r )
	    {
		next if @sequence && $sequence[-1] eq $value;
		push @split, $value if $seen{$value}++;
		push @sequence, $value;
	    }
	    
	    ok( @sequence > 1 && ! @split, "order=$order$suffix puts equal values together" ) ||
		diag("    '$split[0]' is in more than one place");
	    
	    $groups{$suffix} = \@sequence;
	}
	
	is_deeply( $groups{''}, $groups{'.asc'}, "order=$order is ascending" );
	is_deeply( [ reverse @{$groups{'.desc'}} ], $groups{'.asc'},
		   "order=$order.desc reverses order=$order.asc" );
    }
    
    # Two orders together.
    
    my @two = $T->fetch_records("/colls/list.json?base_name=$FAMILY&order=formation,earlyage" .
				"&show=strat", "two orders");
    
    my @wrong = grep { fold($two[$_]{sfm}) eq fold($two[$_-1]{sfm}) &&
			   $two[$_]{eag} > $two[$_-1]{eag} } 1..$#two;
    
    ok( @two > 1 && ! @wrong, "order=formation,earlyage orders by age within each formation" );
};


# Check all_records, and the special parameters limit, offset, and count.

subtest 'all_records, limit, offset, count' => sub {
    
    my @r = $T->fetch_records("/colls/list.json?all_records&limit=20&rowcount", "all_records");
    
    is( scalar(@r), 20, "limit=20 gives 20 collections" );
    
    cmp_ok( $T->get_meta('last', 'records_found'), '>', 100000,
	    "rowcount reports the number of collections" );
    
    my @o = $T->fetch_records("/colls/list.json?all_records&limit=10&offset=10", "offset");
    
    is_deeply( [ record_ids(@o) ], [ record_ids(@r[10..19]) ], "offset skips the first collections" );
    
    my @all = $T->fetch_records("/colls/list.json?base_name=$FAMILY", "base all");
    
    $T->fetch_records("/colls/list.json?base_name=$FAMILY&rowcount&limit=5", "base rowcount");
    
    is( $T->get_meta('last', 'records_found'), scalar(@all),
	"rowcount gives the number of collections selected" );
    
    $T->fetch_nocheck("/colls/list.json?base_name=$FAMILY&show=none&rowcount", "show=none");
    
    is( $T->get_meta('last', 'records_found'), scalar(@all),
	"show=none gives the number of collections selected" );
    
    # Pages of an order with many ties must together give every collection once.
    
    my @pages;
    
    foreach my $offset ( 0, 500, 1000, 1500, 2000 )
    {
	push @pages, fetch_any("/colls/list.json?base_name=$FAMILY&order=formation" .
			       "&limit=500&offset=$offset", "page at $offset");
    }
    
    is_deeply( [ sort(record_ids(@pages)) ], [ sort(record_ids(@all)) ],
	       "the pages of order=formation give every collection once" );
};


# Check colls/byref. It must give the same collections as colls/list, grouped by
# reference in order of reference identifier, and the reference filters must select by
# the reference. It did not group them, and 'refs_' parameters got a 500 response.

subtest 'colls/byref' => sub {
    
    my @list = $T->fetch_records("/colls/list.json?base_name=$FAMILY", "colls/list");
    my @byref = $T->fetch_records("/colls/byref.json?base_name=$FAMILY&show=refattr",
				  "colls/byref");
    
    return unless @list && @byref;
    
    same_set_ok( [ record_ids(@byref) ], [ record_ids(@list) ],
		 "colls/byref gives the same collections as colls/list" );
    
    my @wrong = grep { id_num($byref[$_]{rid}) < id_num($byref[$_-1]{rid}) ||
			   id_num($byref[$_]{rid}) == id_num($byref[$_-1]{rid}) &&
			   id_num($byref[$_]{oid}) < id_num($byref[$_-1]{oid}) } 1..$#byref;
    
    ok( ! @wrong, "they are ordered by reference, then by identifier" ) ||
	diag("    out of order at '$byref[$wrong[0]]{oid}'");
    
    my %count;
    $count{$_->{aut}}++ foreach grep { $_->{aut} } @byref;
    my ($authors) = sort { $count{$b} <=> $count{$a} } keys %count;
    my ($author) = $authors =~ /^([^\s,]+)/;
    
    my @by_author = $T->fetch_records("/colls/byref.json?base_name=$FAMILY&ref_author=$author" .
				      "&show=refattr", "ref_author");
    
    # The author may be any of the authors, so the references are taken from colls/refs.
    
    my @author_refs = $T->fetch_records("/colls/refs.json?base_name=$FAMILY&ref_author=$author",
					"colls/refs ref_author");
    my %author_ref = map { $_->{oid} => 1 } @author_refs;
    
    same_set_ok( [ record_ids(@by_author) ], [ record_ids(grep { $author_ref{$_->{rid}} } @byref) ],
		 "ref_author gives the collections of the references colls/refs gives" );
    subset_ok( [ record_ids(grep { $_->{aut} =~ /^\Q$author/ } @byref) ], [ record_ids(@by_author) ],
	       "including all of those of which they are the first author" );
    
    my @refs = $T->fetch_records("/colls/refs.json?base_name=$FAMILY&refs_created_after=2015",
				 "refs created after");
    my @created = $T->fetch_records("/colls/byref.json?base_name=$FAMILY&refs_created_after=2015",
				    "refs_created_after");
    
    my %ref = map { $_->{oid} => 1 } @refs;
    
    same_set_ok( [ record_ids(@created) ], [ record_ids(grep { $ref{$_->{rid}} } @byref) ],
		 "refs_created_after gives the collections of the references colls/refs gives" );
    
    my @ordered = $T->fetch_records("/colls/byref.json?base_name=$FAMILY&order=earlyage",
				    "order=earlyage");
    
    ok( ! grep( { $ordered[$_]{eag} > $ordered[$_-1]{eag} } 1..$#ordered ),
	"'order' replaces the grouping by reference" );
};


# Check colls/refs. The primary references must be those of the collections that
# colls/list selects, and the secondary references the others that they cite. With
# 'ref_type=all', each reference is returned once with both types. A secondary reference
# had the type 'S' (a specimen reference), and the date and person filters got a 500
# response.

subtest 'colls/refs' => sub {
    
    my @colls = $T->fetch_records("/colls/list.json?base_name=$FAMILY&show=secref",
				  "colls/list");
    
    return unless @colls;
    
    my %primary = map { $_->{rid} => 1 } @colls;
    my %secondary = map { my $c = $_; map { $_ => 1 } grep { $_ ne $c->{rid} } @{$c->{rfs} || []} }
	@colls;
    
    my @prim = $T->fetch_records("/colls/refs.json?base_name=$FAMILY", "primary");
    my @sec = $T->fetch_records("/colls/refs.json?base_name=$FAMILY&ref_type=secondary",
				"secondary");
    my @all = $T->fetch_records("/colls/refs.json?base_name=$FAMILY&ref_type=all", "all");
    
    # Some secondary references of collections are not in the table of references. They
    # cannot be returned, so they are left out.
    
    my %found = map { $_->{oid} => 1 } @sec;
    my $unknown = join(',', grep { ! $found{$_} } keys %secondary);
    
    if ( $unknown )
    {
	my %known = map { $_->{oid} => 1 } fetch_any("/refs/list.json?ref_id=$unknown",
						     "unknown references");
	delete $secondary{$_} foreach grep { ! $known{$_} } split /,/, $unknown;
    }
    
    same_set_ok( [ record_ids(@prim) ], [ keys %primary ],
		 "the default gives the primary references of the collections" );
    same_set_ok( [ record_ids(@sec) ], [ keys %secondary ],
		 "ref_type=secondary gives their secondary references" );
    same_set_ok( [ record_ids(@all) ], [ keys %primary, keys %secondary ],
		 "ref_type=all gives both" );
    is( scalar(@all), scalar(uniq(record_ids(@all))), "with each reference once" );
    
    all_ok( \@prim, sub { $_[0]{rtp} eq 'P' }, "the primary references have the type 'P'" );
    all_ok( \@sec, sub { $_[0]{rtp} eq 'Q' }, "the secondary references have the type 'Q'" );
    all_ok( \@all, sub { $_[0]{rtp} eq join(',', ($primary{$_[0]{oid}} ? 'P' : ()),
					    ($secondary{$_[0]{oid}} ? 'Q' : ())) },
	    "with ref_type=all, each has the types it has" );
    
    my @pbdb = $T->fetch_records("/colls/refs.json?base_name=$FAMILY&ref_type=all&vocab=pbdb",
				 "vocab=pbdb");
    my %name = ( 'P' => 'prim', 'Q' => 'sec', 'P,Q' => 'prim,sec' );
    my %type = map { $_->{oid} => $_->{rtp} } @all;
    
    all_ok( \@pbdb, sub { $_[0]{ref_type} eq $name{$type{"ref:$_[0]{reference_no}"} // ''} },
	    "vocab=pbdb gives the types as 'prim' and 'sec'" );
    
    # The date and person filters.
    
    foreach my $params ( "colls_created_after=2015", "occs_created_after=2015" )
    {
	my @c = fetch_any("/colls/list.json?base_name=$FAMILY&$params", "colls $params");
	my @r = fetch_any("/colls/refs.json?base_name=$FAMILY&$params", "refs $params");
	
	same_set_ok( [ record_ids(@r) ], [ uniq(map { $_->{rid} } @c) ],
		     "$params gives the references of the collections colls/list selects" );
    }
    
    my @created = $T->fetch_records("/colls/refs.json?base_name=$FAMILY&refs_created_after=2015" .
				    "&show=crmod", "refs_created_after");
    
    all_ok( \@created, sub { $_[0]{dcr} ge '2015' },
	    "refs_created_after gives the references created after the date" );
    subset_ok( [ record_ids(@created) ], [ record_ids(@prim) ], "which are some of the primary ones" );
    
    my @by_author = $T->fetch_records("/colls/refs.json?base_name=$FAMILY&ref_author=Tedford",
				      "ref_author");
    
    all_ok( \@by_author, sub { join(' ', map { $_[0]{$_} // '' } qw(al1 al2 oau)) =~ /Tedford/ },
	    "ref_author gives the references of that author" );
};


# Check the parameter 'any_ref_id', which selects the collections for which a reference is
# the primary or a secondary reference. 'ref_id' selects only by the primary reference.

subtest 'any_ref_id' => sub {
    
    my @colls = $T->fetch_records("/colls/list.json?base_name=$FAMILY&show=secref", "colls");
    
    return unless @colls;
    
    # Use the secondary reference cited by the most of these collections.
    
    my %count;
    
    foreach my $c ( @colls )
    {
	$count{$_}++ foreach grep { $_ ne $c->{rid} } @{$c->{rfs} || []};
    }
    
    my ($ref) = sort { $count{$b} <=> $count{$a} } keys %count;
    
    ok( $ref, "found a secondary reference" ) || return;
    
    my @any = $T->fetch_records("/colls/list.json?base_name=$FAMILY&any_ref_id=$ref", "any_ref_id");
    my @primary = fetch_any("/colls/list.json?base_name=$FAMILY&ref_id=$ref", "ref_id");
    
    same_set_ok( [ record_ids(@any) ],
		 [ record_ids(grep { $_->{rid} eq $ref || grep { $_ eq $ref } @{$_->{rfs} || []} }
			      @colls) ],
		 "any_ref_id selects the collections that cite the reference" );
    same_set_ok( [ record_ids(@primary) ], [ record_ids(grep { $_->{rid} eq $ref } @colls) ],
		 "ref_id selects only those for which it is the primary reference" );
    
    # A list of references, and the other collection operations.
    
    my ($other) = grep { $_ ne $ref } map { $_->{rid} } @colls;
    my @two = $T->fetch_records("/colls/list.json?base_name=$FAMILY&any_ref_id=$ref,$other",
				"two references");
    my @other = $T->fetch_records("/colls/list.json?base_name=$FAMILY&any_ref_id=$other",
				  "other reference");
    
    same_set_ok( [ record_ids(@two) ], [ record_ids(@any, @other) ],
		 "a list of references selects the collections of each" );
    
    my @refs = $T->fetch_records("/colls/refs.json?any_ref_id=$ref&ref_type=all", "colls/refs");
    
    ok( grep( { $_->{oid} eq $ref } @refs ), "colls/refs accepts it" );
    
    my @bad = fetch_any("/colls/list.json?any_ref_id=abc", "bad value");
    
    is( scalar(@bad), 0, "a bad value selects nothing" );
};


# Check colls/matchlocal. It must give the same collections as colls/list, and order them
# by distance from the center of the bounding box. The values 'max_ma' and 'min_ma',
# which the collections app sends, got a 400 response.

subtest 'colls/matchlocal' => sub {
    
    my @list = $T->fetch_records("/colls/list.json?base_name=$FAMILY", "colls/list");
    my @match = $T->fetch_records("/colls/matchlocal.json?base_name=$FAMILY", "colls/matchlocal");
    
    return unless @list && @match;
    
    is_deeply( [ record_ids(@match) ], [ record_ids(@list) ],
	       "colls/matchlocal gives the same collections in the same order as colls/list" );
    
    my $box = "lngmin=-110&lngmax=-95&latmin=35&latmax=50";
    
    my @near = $T->fetch_records("/colls/matchlocal.json?base_name=$FAMILY&$box&order=distance",
				 "order=distance");
    
    ok( @near > 1 && ! grep( { $near[$_]{dst} < $near[$_-1]{dst} } 1..$#near ),
	"order=distance gives the collections by distance from the center" );
    
    foreach my $order ( 'max_ma', 'min_ma.asc', 'name', 'id.desc' )
    {
	my @r = $T->fetch_records("/colls/matchlocal.json?base_name=$FAMILY&order=$order",
				  "order=$order");
	my @l = $T->fetch_records("/colls/list.json?base_name=$FAMILY&order=$order",
				  "colls/list order=$order");
	
	is_deeply( [ record_ids(@r) ], [ record_ids(@l) ], "order=$order gives the order of colls/list" );
    }
    
    $T->fetch_nocheck("/colls/matchlocal.json?base_name=$FAMILY&order=distance", "no center");
    
    $T->ok_response_code('400', "order=distance without a bounding box gets a 400 response");
};


# Check the warnings and errors for bad parameters.

subtest 'bad parameters' => sub {
    
    my @cases = ( [ "colls/list.json?base_name=$FAMILY&foo=bar", '400', qr{parameter 'foo'}i,
		    "unknown parameter" ],
		  [ "colls/list.json?show=loc", '400', qr{must specify}i, "no selector" ],
		  [ "colls/list.json?base_name=$FAMILY&order=foo", '400', qr{order}i, "bad order" ],
		  [ "colls/list.json?base_name=$FAMILY&metadata=foo:bar", '400', qr{metadata}i,
		    "bad metadata field" ],
		  [ "colls/list.json?base_name=$FAMILY&timerule=foo", '400', qr{timerule}i,
		    "bad timerule" ],
		  [ "colls/matchlocal.json?all_records", '400', qr{all_records}i,
		    "all_records with colls/matchlocal" ],
		  [ "colls/refs.json?base_name=$FAMILY&ref_type=foo", '400', qr{ref_type}i,
		    "bad ref_type" ],
		  [ "colls/single.json", '400', qr{identifier}i, "no identifier" ],
		  [ "colls/single.json?id=abc", '400', qr{id}i, "bad identifier" ],
		  [ "colls/single.json?id=999999999", '404', undef, "unknown collection" ] );
    
    foreach my $c ( @cases )
    {
	my ($url, $code, $error, $label) = @$c;
	
	$T->fetch_nocheck("/$url", $label);
	
	$T->ok_response_code($code, "$label gets a $code response");
	$T->ok_error_like($error, "$label gets the proper error") if $error;
    }
    
    my @bad = fetch_any("/colls/list.json?coll_id=abc", "bad identifier");
    
    ok( ! @bad, "a bad identifier gives no records" );
    $T->ok_warning_like(qr{coll_id}, "and a warning");
    
    $T->fetch_nocheck("/colls/list.json?base_name=Foobarbazia", "unknown name");
    
    $T->ok_warning_like(qr{Foobarbazia}, "an unknown name gets a warning");
    
    $T->fetch_nocheck("/colls/list.json?base_name=$FAMILY&envtype=foo", "bad envtype");
    
    $T->ok_warning_like(qr{envtype}, "a bad envtype gets a warning");
};


# Check that colls/list gives no records for a selection that has none, rather than an
# error.

subtest 'empty result' => sub {
    
    my @r = fetch_any("/colls/list.json?base_name=$FAMILY&max_ma=0.0001&min_ma=0", "empty");
    
    is( scalar(@r), 0, "a selection with no collections gives none" );
    $T->ok_response_code('200', "and a 200 response");
    
    my @refs = fetch_any("/colls/refs.json?base_name=$FAMILY&max_ma=0.0001&min_ma=0",
			 "empty refs");
    
    is( scalar(@refs), 0, "colls/refs gives no references for it" );
};


# Check the code 'prc' in the compact vocabulary, which gives the basis and precision of
# the coordinates. [Added by Claude under the guidance of Michael McClennen: it was
# always '__', because the fields were looked up under the wrong names.]

subtest 'coordinate basis code' => sub {
    
    my %BASIS = ( 'stated in text' => 'T', 'based on nearby landmark' => 'L',
		  'based on political unit' => 'P', 'estimated from map' => 'M',
		  'unpublished field data' => 'U' );
    my %PREC = ( degrees => 'D', minutes => 'M', seconds => 'S', map { $_ => $_ } 1..8 );
    
    my @r = $T->fetch_records("/colls/list.json?formation=Daohugou&show=loc&extids=no", "com");
    my @p = $T->fetch_records("/colls/list.json?formation=Daohugou&show=loc&vocab=pbdb", "pbdb");
    
    my %p = map { $_->{collection_no} => $_ } @p;
    
    ok( @r && grep( { $_->{prc} ne '__' } @r ), "some collections have a code other than '__'" );
    
    my @bad = grep { my $q = $p{$_->{oid}};
		     $_->{prc} ne ($BASIS{$q->{latlng_basis} // ''} // '_') .
			 ($PREC{$q->{latlng_precision} // ''} // '_') } @r;
    
    ok( ! @bad, "each code gives the basis and precision" ) ||
	diag("    for example $bad[0]{oid}: '$bad[0]{prc}'");
};

