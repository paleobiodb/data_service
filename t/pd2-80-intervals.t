# -*- mode: cperl -*-
#
# PBDB 1.2
# --------
#
# The purpose of this file is to test the operations /data1.2/intervals/single,
# intervals/list, timescales/single, timescales/list, and timescales/diagram, and the
# parameters 'interval', 'interval_id', 'max_ma', and 'min_ma' with which the other
# operations select records by age.
#
# Added by Claude under the guidance of Michael McClennen.
#
# These tests run against the live data, so they check that the results are consistent
# with each other rather than checking exact counts. Each subtest fetches everything it
# needs, and does not depend on the others.

use strict;

use Test::More tests => 11;

use lib qw(lib ../lib t);

use Tester;


# Use the following intervals and scales in the tests. If these ever become unsuitable,
# they can be replaced with other values here.

my $ICS = 'tsc:1';			# the International Chronostratigraphic Timescale
my $EPOCH = 'Miocene';			# an epoch of the ICS
my $EPOCH_ID = 'int:35';		# its identifier
my @RANGE = ('Jurassic', 'Cretaceous');	# two adjacent periods
my $DASHED = 'Nemakit-Daldynian';	# an interval whose name contains a dash

# Start by creating an instance of the Tester class, with which to conduct the
# following tests.

my $T = Tester->new({ prefix => 'data1.2' });


# Return the identifiers of a list of records.

sub record_ids {
    
    return map { $_->{oid} } @_;
}


# Check that every value in the first list is also in the second list.

sub subset_ok {
    
    my ($sub, $super, $message) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    my %super = map { $_ => 1 } @$super;
    my @missing = grep { ! $super{$_} } @$sub;
    
    ok( ! @missing, $message ) ||
	diag("    " . scalar(@missing) . " of " . scalar(@$sub) . " not found, " .
	     "for example '$missing[0]'");
}


# Check that every record satisfies the specified condition.

sub all_ok {
    
    my ($records, $condition, $message) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    my @bad = grep { ! $condition->($_) } @$records;
    
    ok( @$records && ! @bad, $message ) ||
	diag("    " . (@$records ? scalar(@bad) . " of " . scalar(@$records) .
			 " do not, for example '" . ($bad[0]{nam} // $bad[0]{oid}) . "'"
			 : "no records"));
}


# Check that a list of values is in order, ascending or descending.

sub ordered_ok {
    
    my ($values, $dir, $numeric, $message) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    my @wrong = grep {
	my $c = $numeric ? $values->[$_] - $values->[$_-1] : $values->[$_] cmp $values->[$_-1];
	$dir eq 'asc' ? $c < -1e-9 : $c > 1e-9 } 1..$#$values;
    
    ok( @$values > 1 && ! @wrong, $message ) ||
	diag("    out of order at position " . ($wrong[0] // '?'));
}


# Return the number of records found by a request, using 'rowcount'.

sub count_of {
    
    my ($url, $label) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    $T->fetch_nocheck("$url&rowcount&limit=0", $label);
    
    return $T->get_meta('last', 'records_found');
}


# Check intervals/single, by identifier and by name.

subtest 'intervals/single' => sub {
    
    my ($by_name) = $T->fetch_records("/intervals/single.json?name=$EPOCH", "by name");
    my ($by_id) = $T->fetch_records("/intervals/single.json?id=$EPOCH_ID", "by identifier");
    my ($lower) = $T->fetch_records("/intervals/single.json?name=" . lc $EPOCH, "lowercase");
    
    return unless $by_name;
    
    is( $by_name->{oid}, $EPOCH_ID, "the name gives the interval" );
    is_deeply( $by_id, $by_name, "the identifier gives the same" );
    is_deeply( $lower, $by_name, "the name is not case-sensitive" );
    ok( $by_name->{itp} eq 'epoch' && $by_name->{eag} > $by_name->{lag},
	"it is an epoch with its ages" );
    
    my ($colls) = $T->fetch_records("/intervals/single.json?id=$EPOCH_ID&show=colls", "show=colls");
    
    ok( $colls->{nco} > 0 && $colls->{nmc} >= $colls->{nco} && $colls->{nmo} > $colls->{nmc},
	"show=colls gives the numbers of collections and occurrences" );
    
    $T->fetch_nocheck("/intervals/single.json?name=Foobar", "unknown");
    
    $T->ok_response_code('404', "an unknown interval gets a 404 response");
};


# Check intervals/list: the selection by scale, type, identifier, and name, and the
# parents of the intervals.

subtest 'intervals/list' => sub {
    
    my @ics = $T->fetch_records("/intervals/list.json?scale_id=$ICS", "the ICS");
    
    return unless @ics;
    
    all_ok( \@ics, sub { $_[0]{tsc} eq $ICS }, "scale_id gives the intervals of the scale" );
    
    my %by_id = map { $_->{oid} => $_ } @ics;
    
    all_ok( [ grep { $_->{pid} && $by_id{$_->{pid}} } @ics ],
	    sub { my $p = $by_id{$_[0]{pid}};
		  $p->{eag} >= $_[0]{eag} - 1e-9 && $p->{lag} <= $_[0]{lag} + 1e-9 },
	    "each interval lies within its parent" );
    
    my @periods = $T->fetch_records("/intervals/list.json?scale_id=$ICS&type=period", "periods");
    
    is_deeply( [ record_ids(@periods) ], [ record_ids(grep { $_->{itp} eq 'period' } @ics) ],
	       "type=period gives the periods, in the same order" );
    
    my @named = $T->fetch_records("/intervals/list.json?name=" . join(',', @RANGE), "names");
    
    is_deeply( [ sort map { $_->{nam} } @named ], [ sort @RANGE ], "name gives the named intervals" );
    
    my @ids = $T->fetch_records("/intervals/list.json?id=" . join(',', record_ids(@named)), "ids");
    
    is_deeply( [ sort { $a cmp $b } record_ids(@ids) ], [ sort { $a cmp $b } record_ids(@named) ], "id gives the same" );
    
    my @unknown = $T->fetch_records("/intervals/list.json?name=$EPOCH,Foobar", "with an unknown name");
    
    is( scalar(@unknown), 1, "an unknown name is left out" );
    $T->ok_warning_like(qr{Foobar}, "with a warning");
};


# Check the selection of intervals by age and time rule.

subtest 'intervals/list by age' => sub {
    
    my ($min, $max) = (100, 200);
    my %r;
    
    foreach my $rule ( qw(contain major overlap) )
    {
	$r{$rule} = [ $T->fetch_records("/intervals/list.json?scale_id=$ICS&min_ma=$min" .
					"&max_ma=$max&timerule=$rule", "timerule=$rule") ];
    }
    
    my @default = $T->fetch_records("/intervals/list.json?scale_id=$ICS&min_ma=$min&max_ma=$max",
				    "default");
    
    is_deeply( [ record_ids(@default) ], [ record_ids(@{$r{contain}}) ], "the default is contain" );
    all_ok( $r{contain}, sub { $_[0]{eag} <= $max && $_[0]{lag} >= $min },
	    "contain gives intervals within the range" );
    all_ok( $r{overlap}, sub { $_[0]{eag} > $min && $_[0]{lag} < $max },
	    "overlap gives intervals that overlap the range" );
    subset_ok( [ record_ids(@{$r{contain}}) ], [ record_ids(@{$r{major}}) ],
	       "contain is a subset of major" );
    subset_ok( [ record_ids(@{$r{major}}) ], [ record_ids(@{$r{overlap}}) ],
	       "major is a subset of overlap" );
};


# Check the orders of intervals/list.

subtest 'intervals/list order' => sub {
    
    my $url = "/intervals/list.json?scale_id=$ICS&type=epoch";
    
    my @age = $T->fetch_records("$url&order=age", "order=age");
    my @desc = $T->fetch_records("$url&order=age.desc", "order=age.desc");
    my @name = $T->fetch_records("$url&order=name", "order=name");
    my @named = $T->fetch_records("$url&order=name.desc", "order=name.desc");
    
    ordered_ok( [ map { $_->{lag} } @age ], 'asc', 1, "order=age gives the youngest first" );
    ordered_ok( [ map { $_->{eag} } @desc ], 'desc', 1, "order=age.desc gives the oldest first" );
    ordered_ok( [ map { $_->{nam} } @name ], 'asc', 0, "order=name orders by name" );
    ordered_ok( [ map { $_->{nam} } @named ], 'desc', 0, "order=name.desc reverses it" );
    
    my @limited = $T->fetch_records("$url&limit=3", "limit");
    
    is( scalar(@limited), 3, "limit=3 gives 3 intervals" );
    is( count_of($url, "rowcount"), scalar(@age), "rowcount gives the number of intervals" );
};


# Check timescales/single and timescales/list.

subtest 'timescales' => sub {
    
    my @all = $T->fetch_records("/timescales/list.json?all_records", "all scales");
    
    return unless @all;
    
    my ($ics) = $T->fetch_records("/timescales/single.json?id=$ICS", "the ICS");
    my ($by_name) = $T->fetch_records("/timescales/single.json?name=$ics->{nam}", "by name");
    
    is_deeply( $by_name, $ics, "a scale can be selected by name" );
    ok( grep( { $_->{oid} eq $ICS } @all ), "all_records includes it" );
    
    my ($colls) = $T->fetch_records("/timescales/single.json?id=$ICS&show=colls", "show=colls");
    
    cmp_ok( $colls->{nco}, '>', 0, "show=colls gives the number of collections" );
    
    my @two = $T->fetch_records("/timescales/list.json?id=$ICS,tsc:999999", "with an unknown id");
    
    is_deeply( [ record_ids(@two) ], [ $ICS ], "an unknown identifier is left out" );
    
    # The type of interval: each scale must have at least one interval of that type.
    
    my @zones = $T->fetch_records("/timescales/list.json?type=zone", "type=zone");
    my ($zoned) = @zones;
    my @zone_ints = $T->fetch_records("/intervals/list.json?scale_id=$zoned->{oid}&type=zone",
				      "its zones");
    
    ok( @zones && @zone_ints, "type=zone gives scales with zones" );
    
    $T->fetch_nocheck("/timescales/single.json?name=Foobar", "unknown scale");
    
    $T->ok_response_code('404', "an unknown scale gets a 404 response");
};


# Check the selection of scales by age. As documented, the scales must lie within the
# range; every scale that overlapped it was selected.

subtest 'timescales by age' => sub {
    
    my @all = $T->fetch_records("/timescales/list.json?all_records", "all scales");
    my @min = $T->fetch_records("/timescales/list.json?min_ma=100", "min_ma");
    my @max = $T->fetch_records("/timescales/list.json?max_ma=66", "max_ma");
    my @both = $T->fetch_records("/timescales/list.json?min_ma=0.01&max_ma=70", "both");
    
    return unless @all;
    
    is_deeply( [ sort { $a cmp $b } record_ids(@min) ], [ sort { $a cmp $b } record_ids(grep { $_->{lag} >= 100 } @all) ],
	       "min_ma gives the scales whose late boundary is at least that old" );
    is_deeply( [ sort { $a cmp $b } record_ids(@max) ], [ sort { $a cmp $b } record_ids(grep { $_->{eag} <= 66 } @all) ],
	       "max_ma gives the scales whose early boundary is at most that old" );
    is_deeply( [ sort { $a cmp $b } record_ids(@both) ],
	       [ sort { $a cmp $b } record_ids(grep { $_->{lag} >= 0.01 && $_->{eag} <= 70 } @all) ],
	       "both give the scales within the range" );
};


# Check timescales/diagram: the portion displayed, and the highlighting of an interval or
# a range. 'range' was documented but ignored.

subtest 'timescales/diagram' => sub {
    
    my ($full) = $T->fetch_records("/timescales/diagram.json?id=$ICS", "full diagram");
    my ($part) = $T->fetch_records("/timescales/diagram.json?id=$ICS&display=Mesozoic",
				   "display=Mesozoic");
    
    return unless $full && $part;
    
    ok( $full->{dgr} =~ /<table/ && ref $full->{bnd} eq 'ARRAY', "the diagram is an HTML table" );
    cmp_ok( scalar(@{$part->{bnd}}), '<', scalar(@{$full->{bnd}}),
	    "display shows part of the scale" );
    
    my ($one) = $T->fetch_records("/timescales/diagram.json?id=$ICS&interval=$EPOCH", "interval");
    
    is( scalar(() = $one->{dgr} =~ /ts_highlight/g), 1, "interval highlights that interval" );
    
    # A range highlights every interval of the scale within it, which intervals/list gives
    # with the rule 'contain'.
    
    my @range = $T->fetch_records("/intervals/list.json?name=" . join(',', @RANGE), "range");
    my ($b, $t) = ( (sort { $b <=> $a } map { $_->{eag} } @range)[0],
		    (sort { $a <=> $b } map { $_->{lag} } @range)[0] );
    my @within = $T->fetch_records("/intervals/list.json?scale_id=$ICS&max_ma=$b&min_ma=$t",
				   "intervals within it");
    
    foreach my $value ( join('-', @RANGE), join('-', record_ids(reverse @range)) )
    {
	my ($d) = $T->fetch_records("/timescales/diagram.json?id=$ICS&range=$value", "range=$value");
	
	is( scalar(() = $d->{dgr} =~ /ts_highlight/g), scalar(@within),
	    "range=$value highlights the intervals within it" );
    }
    
    $T->fetch_nocheck("/timescales/diagram.json?id=$ICS&range=Foobar-Jurassic", "bad range");
    
    $T->ok_response_code('400', "an unknown interval in a range gets a 400 response");
};


# Check the parameter 'interval' of the other operations. A name containing a dash could
# not be given, since the value was split on dashes, and an identifier such as 'int:35'
# was not recognized.

subtest 'the parameter interval' => sub {
    
    my $url = "/colls/list.json?base_name=Mammalia";
    
    my $name = count_of("$url&interval=$EPOCH", "by name");
    
    cmp_ok( $name, '>', 0, "interval=$EPOCH selects collections" );
    is( count_of("$url&interval=$EPOCH_ID", "by identifier"), $name,
	"interval=$EPOCH_ID selects the same" );
    is( count_of("$url&interval_id=$EPOCH_ID", "interval_id"), $name, "and interval_id" );
    
    my $dash = count_of("$url&interval=" . join('-', @RANGE), "range with a dash");
    
    is( count_of("$url&interval=" . join(',', @RANGE), "range with a comma"), $dash,
	"a range can be given with a dash or a comma" );
    is( count_of("$url&interval=" . join(' - ', @RANGE), "range with spaces"), $dash,
	"or with spaces around the dash" );
    
    $T->fetch_nocheck("/colls/list.json?interval=$DASHED&rowcount&limit=0", "dashed name");
    
    $T->ok_response_code('200', "a name containing a dash is accepted");
    cmp_ok( $T->get_meta('last', 'records_found'), '>', 0, "and selects collections" );
    
    $T->fetch_nocheck("$url&interval=$EPOCH,Foobar", "unknown name");
    
    $T->ok_response_code('400', "an unknown interval gets a 400 response");
    $T->ok_error_like(qr{Foobar}, "naming it");
};


# Check that max_ma and min_ma give the same as the interval with those bounds.

subtest 'max_ma and min_ma' => sub {
    
    my ($int) = $T->fetch_records("/intervals/single.json?name=$EPOCH", "the interval");
    
    return unless $int;
    
    my $url = "/colls/list.json?base_name=Mammalia";
    
    is( count_of("$url&max_ma=$int->{eag}&min_ma=$int->{lag}", "ages"),
	count_of("$url&interval=$EPOCH", "name"), "the ages of an interval select the same as its name" );
    
    $T->fetch_nocheck("$url&max_ma=10&min_ma=20", "reversed");
    
    $T->ok_response_code('400', "min_ma greater than max_ma gets a 400 response");
};


# Check the errors for bad parameters.

subtest 'bad parameters' => sub {
    
    my @cases = ( [ "intervals/list.json", '400', qr{must specify|parameter}i, "no selector" ],
		  [ "intervals/list.json?scale_id=$ICS&order=foo", '400', qr{order}i, "bad order" ],
		  [ "intervals/single.json", '400', qr{must specify|id|name}i, "no interval" ],
		  [ "timescales/list.json", '400', qr{must specify|parameter}i, "no scale selector" ],
		  [ "timescales/diagram.json?id=tsc:999999", '400', qr{not defined}i,
		    "diagram of an unknown scale" ] );
    
    foreach my $c ( @cases )
    {
	my ($url, $code, $error, $label) = @$c;
	
	$T->fetch_nocheck("/$url", $label);
	
	$T->ok_response_code($code, "$label gets a $code response");
	$T->ok_error_like($error, "$label gets the proper error") if $error;
    }
    
    # A bad interval type gets a warning and selects nothing, as for the other list
    # parameters. All of the intervals were returned.
    
    foreach my $op ( "intervals/list.json?scale_id=$ICS&type=foo", "timescales/list.json?type=foo" )
    {
	$T->fetch_nocheck("/$op", "bad type");
	
	$T->ok_response_code('200', "$op gets a 200 response");
	$T->ok_warning_like(qr{type}, "with a warning");
	$T->ok_no_records("and no records");
    }
};


# Check that the formats give the same intervals.

subtest 'formats' => sub {
    
    my @json = $T->fetch_records("/intervals/list.json?scale_id=$ICS&type=period&vocab=pbdb", "json");
    my @txt = $T->fetch_records("/intervals/list.txt?scale_id=$ICS&type=period", "txt");
    
    is_deeply( [ map { $_->{interval_name} } @txt ], [ map { $_->{interval_name} } @json ],
	       "txt gives the same intervals as json" );
};
