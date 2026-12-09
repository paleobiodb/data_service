# -*- mode: cperl -*-
#
# PBDB 1.2
# --------
#
# The purpose of this file is to test the operations /data1.2/strata/list and strata/auto,
# which return geological strata, and occs/strata, which returns the strata of a set of
# occurrences. The strata are compared with the collections that colls/list selects by
# stratum.
#
# Added by Claude under the guidance of Michael McClennen.
#
# These tests run against the live data, so they check that the results are consistent
# with each other and with colls/list rather than checking exact counts. Each subtest
# fetches everything it needs, and does not depend on the others.

use strict;

use feature 'unicode_strings';
use feature 'fc';

use Test::More tests => 11;

use List::Util qw(sum max min);

use lib qw(lib ../lib t);

use Tester;


# Use the following strata and other values in the tests. If these ever become
# unsuitable, they can be replaced with other values here.

my @FORMATIONS = ('Brule', 'Morrison', 'Hell Creek');	# formations with many collections
my $GROUP = 'White River';		# a group with formations and members
my $PREFIX = 'Hell';			# the beginning of the names of strata of each rank
my $TAXON = 'Canis';			# a taxon found in many strata

# A bounding box with many strata in it, as for the example of strata/list.

my $BOX = "lngmin=0&lngmax=15&latmin=0&latmax=15";

# Start by creating an instance of the Tester class, with which to conduct the
# following tests.

my $T = Tester->new({ prefix => 'data1.2' });


# Return the name of a stratum record: its group, formation, and member.

sub stratum {
    
    my ($r) = @_;
    
    return join('/', map { $r->{$_} // '' } qw(sgr sfm smb));
}


# Return the records fetched by the specified URL, allowing an empty result.

sub fetch_any {
    
    my ($url, $label) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    return $T->fetch_records($url, $label, { no_records_ok => 1 });
}


# Check that every record satisfies the specified condition. If not, report how many do
# not, and the first one.

sub all_ok {
    
    my ($records, $condition, $message) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    my @bad = grep { ! $condition->($_) } @$records;
    
    ok( @$records && ! @bad, $message ) ||
	diag("    " . (@$records ? scalar(@bad) . " of " . scalar(@$records) .
			 " do not, for example '" . ($bad[0]{nam} // stratum($bad[0])) . "'"
			 : "no records"));
}


# Check that the strata of each formation agree with the collections that colls/list
# selects by that formation: the number of collections and occurrences, the ages, the
# countries, and (with 'coords') the geographic bounds.

subtest 'strata/list and colls/list' => sub {
    
    foreach my $formation ( @FORMATIONS )
    {
	my @strata = $T->fetch_records("/strata/list.json?name=$formation fm&rank=formation" .
				       "&show=coords", "strata $formation");
	my @colls = $T->fetch_records("/colls/list.json?strat=$formation fm&show=loc",
				      "colls $formation");
	
	next unless @strata && @colls;
	
	all_ok( \@strata, sub { fc($_[0]{sfm}) =~ /\Q@{[fc $formation]}/ },
		"the formation of every stratum of $formation contains the name" );
	is( sum(map { $_->{nco} } @strata), scalar(@colls),
	    "they have the number of collections colls/list gives" );
	is( sum(map { $_->{noc} } @strata), sum(map { $_->{noc} } @colls),
	    "and the number of occurrences" );
	is( max(map { $_->{eag} } @strata), max(map { $_->{eag} } @colls), "and the early age" );
	is( min(map { $_->{lag} } @strata), min(map { $_->{lag} } @colls), "and the late age" );
	is_deeply( [ sort keys %{{ map { $_ => 1 } map { split /,/, $_->{cc2} } @strata }} ],
		   [ sort keys %{{ map { $_->{cc2} => 1 } @colls }} ], "and the countries" );
	is( min(map { $_->{ly1} } @strata), min(map { $_->{lat} } @colls),
	    "and the least latitude" );
	is( max(map { $_->{lx2} } @strata), max(map { $_->{lng} } @colls),
	    "and the greatest longitude" );
    }
};


# Check the parameter 'rank'. Each record must have a name at that rank, and none at a
# lower rank. Records without a name were returned for the collections that have none.

subtest 'rank' => sub {
    
    my @group = $T->fetch_records("/strata/list.json?name=$GROUP gp&rank=group", "group");
    my @formation = $T->fetch_records("/strata/list.json?name=$GROUP gp&rank=formation",
				      "formation");
    my @member = $T->fetch_records("/strata/list.json?name=$GROUP gp&rank=member", "member");
    my @any = $T->fetch_records("/strata/list.json?name=$GROUP gp", "any rank");
    
    return unless @group && @formation && @member;
    
    is( scalar(@group), 1, "rank=group gives one record for the group" );
    all_ok( \@group, sub { $_[0]{sgr} && ! $_[0]{sfm} && ! $_[0]{smb} },
	    "with no formation or member" );
    all_ok( \@formation, sub { $_[0]{sfm} && ! $_[0]{smb} },
	    "rank=formation gives records with a formation and no member" );
    all_ok( \@member, sub { $_[0]{smb} }, "rank=member gives records with a member" );
    
    is( sum(map { $_->{nco} } @any), $group[0]{nco},
	"the strata of the group at all ranks have the collections of the group" );
    cmp_ok( sum(map { $_->{nco} } @formation), '<=', $group[0]{nco},
	    "its formations have at most as many" );
    
    my @box = $T->fetch_records("/strata/list.json?$BOX&rank=formation", "bounding box");
    
    all_ok( \@box, sub { $_[0]{sfm} }, "every stratum in a bounding box has a formation" );
    
    my @box_any = $T->fetch_records("/strata/list.json?$BOX", "bounding box, any rank");
    
    all_ok( \@box_any, sub { $_[0]{sgr} || $_[0]{sfm} || $_[0]{smb} },
	    "with no rank, every stratum has a name" );
};


# Check the matching of names: a name matches any part of a stratum name, the wildcards
# '%' and '_', a list of names, a suffix for the rank, and negation. Characters that
# have a meaning in a regular expression got a 500 response.

subtest 'name' => sub {
    
    my ($formation) = @FORMATIONS;
    my $part = substr($formation, 1, 3);
    
    my @full = $T->fetch_records("/strata/list.json?name=$formation", "full name");
    my @partial = $T->fetch_records("/strata/list.json?name=$part", "partial name");
    my $wild_re = substr($formation, 0, 2) . "." . substr($formation, 3);
    my @wild = $T->fetch_records("/strata/list.json?name=" . substr($formation, 0, 2) .
				 "_" . substr($formation, 3) . "%", "wildcards");
    
    return unless @full;
    
    my %partial = map { stratum($_) => 1 } @partial;
    
    ok( ! grep( { ! $partial{stratum($_)} } @full ), "a part of the name matches the strata" );
    all_ok( \@partial, sub { stratum($_[0]) =~ /\Q$part/i }, "and every one contains it" );
    all_ok( \@wild, sub { stratum($_[0]) =~ /$wild_re/i }, "the wildcards match any character" );
    ok( grep( { stratum($_) =~ /\Q$formation/i } @wild ), "including the name" );
    
    my @two = $T->fetch_records("/strata/list.json?name=" . join(',', @FORMATIONS[0,1]) .
				"&rank=formation", "two names");
    
    is_deeply( [ sort map { fc $_->{sfm} } @two ],
	       [ sort map { fc $_->{sfm} }
		 map { $T->fetch_records("/strata/list.json?name=$_&rank=formation", $_) }
		 @FORMATIONS[0,1] ],
	       "a list of names gives the strata of each" );
    
    my @fm = $T->fetch_records("/strata/list.json?name=$formation fm", "suffix fm");
    
    all_ok( \@fm, sub { fc($_[0]{sfm}) =~ /\Q@{[fc $formation]}/ },
	    "the suffix 'fm' selects only strata whose formation contains it" );
    
    my @box = $T->fetch_records("/strata/list.json?$BOX", "bounding box");
    my ($name) = grep { $_ } map { $_->{sfm} } @box;
    my @not = fetch_any("/strata/list.json?$BOX&name=!$name", "negated");
    
    ok( @not && ! grep( { fc(stratum($_)) =~ /\Q@{[fc $name]}/ } @not ),
	"a negated name leaves out the strata that contain it" );
    
    foreach my $value ( "$formation(", "$formation\[", "$formation%2B", "$formation*" )
    {
	my @r = fetch_any("/strata/list.json?name=$value", "name=$value");
	
	$T->ok_response_code('200', "name=$value gets a 200 response");
	is( scalar(@r), 0, "and no strata" );
    }
    
    $T->fetch_nocheck("/strata/list.json?name=(", "no letters");
    
    $T->ok_warning_like(qr{'name'}, "a name with no letters gets a warning about 'name'");
    
    # The parameter 'strat' of colls/list uses the same matching.
    
    my @colls = fetch_any("/colls/list.json?strat=$formation(", "strat");
    
    $T->ok_response_code('200', "strat=$formation( gets a 200 response");
    
    @colls = fetch_any("/colls/list.json?formation=$formation(", "formation");
    
    $T->ok_response_code('200', "formation=$formation( gets a 200 response");
};


# Check the parameter 'strat' of colls/list with names of more than one rank. The names
# of each rank are combined with 'or', and the ranks with 'and', so that a group and a
# formation select the collections of that formation in that group. A name without a
# rank must match a name of any rank. All of the names were combined with 'or'.

subtest 'strat with several ranks' => sub {
    
    my @group = $T->fetch_records("/colls/list.json?strat=$GROUP gp&show=strat", "group");
    
    return unless @group;
    
    # Use the formation of the group with the most collections, and a formation that is
    # not in the group.
    
    my %count;
    
    $count{$_->{sfm}}++ foreach grep { $_->{sfm} } @group;
    
    my ($formation) = sort { $count{$b} <=> $count{$a} || $a cmp $b } keys %count;
    my $in_formation = sub { fc($_[0]{sfm} // '') =~ /\Q@{[fc $_[1]]}/ };
    
    my ($other) = grep { my $f = $_; ! grep { $in_formation->($_, $f) } @group }
	@FORMATIONS;
    
    my @both = $T->fetch_records("/colls/list.json?strat=$GROUP gp,$formation fm&show=strat",
				 "group and formation");
    
    my @expected = grep { $in_formation->($_, $formation) } @group;
    
    is_deeply( [ sort map { $_->{oid} } @both ], [ sort map { $_->{oid} } @expected ],
	       "a group and a formation select the collections of the formation in the group" );
    
    cmp_ok( scalar(@both), '<', scalar(@group), "which are fewer than those of the group" );
    
    my @reversed = $T->fetch_records("/colls/list.json?strat=$formation fm,$GROUP gp",
				     "formation and group");
    
    is_deeply( [ sort map { $_->{oid} } @reversed ], [ sort map { $_->{oid} } @both ],
	       "the order of the names does not matter" );
    
    my @none = fetch_any("/colls/list.json?strat=$GROUP gp,$other fm", "other formation");
    
    is( scalar(@none), 0, "a group and a formation that is not in it select nothing" );
    
    # A name without a rank may match the group.
    
    my @any = $T->fetch_records("/colls/list.json?strat=$GROUP,$formation fm&show=strat",
				"name without a rank");
    
    all_ok( \@any, sub { $in_formation->($_[0], $formation) &&
			     fc(stratum($_[0])) =~ /\Q@{[fc $GROUP]}/ },
	    "a name without a rank and a formation must both match" );
    
    cmp_ok( scalar(@any), '>=', scalar(@both), "and include the group and formation" );
    
    # Two formations are still combined with 'or'.
    
    my ($f1, $f2) = @FORMATIONS;
    
    my ($n1, $n2, $n12) = map { strat_count("strat=$_") }
	("$f1 fm", "$f2 fm", "$f1 fm,$f2 fm");
    
    is( $n12, $n1 + $n2, "two formations select the collections of either" );
    
    # A negated list excludes the collections that match all of its ranks.
    
    my ($all, $pos, $neg) = map { strat_count("cc=US$_") }
	("", "&strat=$GROUP gp,$formation fm", "&strat=!$GROUP gp,$formation fm");
    
    is( $neg, $all - $pos, "a negated group and formation exclude only their collections" );
};


# Return the number of collections that colls/list selects with the specified parameters.

sub strat_count {
    
    my ($params) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    $T->fetch_nocheck("/colls/list.json?$params&limit=0&rowcount", $params);
    
    return $T->get_meta('last', 'records_found');
}



# Check the geographic selection, by bounding box and by 'loc'.

subtest 'geography' => sub {
    
    my @box = $T->fetch_records("/strata/list.json?$BOX&show=coords", "bounding box");
    
    return unless @box;
    
    all_ok( \@box, sub { $_[0]{lx1} >= 0 && $_[0]{lx2} <= 15 && $_[0]{ly1} >= 0 &&
			     $_[0]{ly2} <= 15 }, "the strata of a bounding box are within it" );
    
    my @loc = $T->fetch_records("/strata/list.json?loc=POLYGON((0 0,15 0,15 15,0 15,0 0))",
				"loc");
    
    is_deeply( [ map { stratum($_) } @loc ], [ map { stratum($_) } @box ],
	       "a polygon of the same box gives the same strata" );
    
    my ($formation) = @FORMATIONS;
    my @all = $T->fetch_records("/colls/list.json?strat=$formation fm&show=loc", "colls");
    
    # The bound is halfway between two latitudes, so that no collection lies on it.
    
    my @lats = sort { $a <=> $b } keys %{{ map { $_->{lat} => 1 } @all }};
    my $lat = ($lats[int(@lats / 2)] + $lats[int(@lats / 2) - 1]) / 2;
    my @north = grep { $_->{lat} > $lat } @all;
    my @strata = $T->fetch_records("/strata/list.json?name=$formation fm&rank=formation" .
				   "&lngmin=-180&lngmax=180&latmin=$lat&latmax=90", "north half");
    
    is( sum(map { $_->{nco} } @strata), scalar(@north),
	"a bounding box counts only the collections within it" );
};


# Check all_records, limit, offset, and rowcount.

subtest 'all_records, limit, offset, count' => sub {
    
    my @r = $T->fetch_records("/strata/list.json?all_records&limit=20&rowcount", "all_records");
    
    is( scalar(@r), 20, "limit=20 gives 20 strata" );
    cmp_ok( $T->get_meta('last', 'records_found'), '>', 10000, "rowcount reports the number" );
    
    my @o = $T->fetch_records("/strata/list.json?all_records&limit=10&offset=10", "offset");
    
    is_deeply( [ map { stratum($_) } @o ], [ map { stratum($_) } @r[10..19] ],
	       "offset skips the first strata" );
};


# Check strata/auto. The names must begin with the given prefix, in order of the number
# of occurrences, and the suffixes and 'rank' must select the rank. A name shorter than
# 3 characters got a 500 response, the documented suffixes 'f' and 'g' matched nothing,
# 'rank=member' got a 400 response, and a latitude bound of 0 was ignored.

subtest 'strata/auto' => sub {
    
    my @r = $T->fetch_records("/strata/auto.json?name=$PREFIX", "prefix");
    
    return unless @r;
    
    all_ok( \@r, sub { $_[0]{nam} =~ /^\Q$PREFIX/i }, "the names begin with the prefix" );
    ok( ! grep( { $r[$_]{noc} > $r[$_-1]{noc} } 1..$#r ),
	"they are in order of the number of occurrences" );
    my %once = map { ("$_->{nam}/$_->{rnk}" => 1) } @r;
    
    is( scalar(@r), scalar(keys %once), "each stratum is listed once" );
    
    my %rank = ( f => 'Fm', fm => 'Fm', g => 'Gp', gp => 'Gp', m => 'Mbr', mbr => 'Mbr' );
    
    foreach my $suffix ( sort keys %rank )
    {
	my @s = fetch_any("/strata/auto.json?name=$PREFIX $suffix", "suffix $suffix");
	my @expected = grep { $_->{rnk} eq $rank{$suffix} } @r;
	
	is_deeply( [ map { $_->{nam} } @s ], [ map { $_->{nam} } @expected ],
		   "the suffix '$suffix' selects the strata of rank $rank{$suffix}" );
    }
    
    foreach my $rank ( qw(formation group member) )
    {
	my @s = fetch_any("/strata/auto.json?name=$PREFIX&rank=$rank", "rank=$rank");
	my $code = { formation => 'Fm', group => 'Gp', member => 'Mbr' }->{$rank};
	
	is_deeply( [ map { $_->{nam} } @s ], [ map { $_->{nam} } grep { $_->{rnk} eq $code } @r ],
		   "rank=$rank selects the strata of rank $code" );
    }
    
    my ($formation) = grep { $_ =~ /^\Q$PREFIX/ } @FORMATIONS;
    my ($stratum) = grep { $_->{nam} eq $formation } @r;
    my ($list) = $T->fetch_records("/strata/list.json?name=$formation fm&rank=formation",
				   "strata/list");
    
    cmp_ok( $stratum->{nco}, '>=', $list->{nco},
	    "the number of collections is the total for all countries" );
    
    my @south = fetch_any("/strata/auto.json?name=$PREFIX&latmin=-90&latmax=0", "south");
    my @north = fetch_any("/strata/auto.json?name=$PREFIX&latmin=0&latmax=90", "north");
    my @west = fetch_any("/strata/auto.json?name=$PREFIX&lngmin=-180&lngmax=-30", "west");
    
    ok( ! grep( { $_->{nam} eq $formation } @south ), "latmax=0 leaves out $formation" );
    ok( grep( { $_->{nam} eq $formation } @north ), "latmin=0 includes it" );
    ok( grep( { $_->{nam} eq $formation } @west ), "and so does a box of longitudes" );
    
    my @limited = $T->fetch_records("/strata/auto.json?name=$PREFIX&limit=2", "limit");
    
    is( scalar(@limited), 2, "limit=2 gives 2 strata" );
    
    $T->fetch_nocheck("/strata/auto.json?name=He", "short name");
    
    $T->ok_response_code('400', "a name with fewer than 3 characters gets a 400 response");
    $T->ok_error_like(qr{3 characters}, "and the proper error");
};


# Check the strata in the combined auto-completion. They must be those of strata/auto,
# each once. Without grouping, they were made into a single record.

subtest 'combined/auto' => sub {
    
    my @auto = $T->fetch_records("/strata/auto.json?name=$PREFIX", "strata/auto");
    my @combined = $T->fetch_records("/combined/auto.json?name=$PREFIX&type=str",
				     "combined/auto");
    
    return unless @auto && @combined;
    
    is_deeply( [ map { "$_->{nam}/$_->{nco}" } @combined ], [ map { "$_->{nam}/$_->{nco}" } @auto ],
	       "combined/auto gives the strata of strata/auto, with the same counts" );
};


# Check occs/strata. The ages must be the bounds of the occurrences in each stratum. The
# early age was the least, rather than the greatest.

subtest 'occs/strata' => sub {
    
    my @strata = $T->fetch_records("/occs/strata.json?base_name=$TAXON", "occs/strata");
    
    return unless @strata;
    
    my ($stratum) = sort { $b->{noc} <=> $a->{noc} } grep { $_->{sfm} && ! $_->{smb} } @strata;
    
    ok( $stratum, "found a formation" ) || return;
    
    my @occs = $T->fetch_records("/occs/list.json?base_name=$TAXON&formation=$stratum->{sfm}" .
				 "&show=strat", "occs/list");
    my @in = grep { ($_->{sgr} // '') eq ($stratum->{sgr} // '') && ! $_->{smb} } @occs;
    
    is( $stratum->{eag}, max(map { $_->{eag} } @in), "the early age is the greatest" );
    is( $stratum->{lag}, min(map { $_->{lag} } @in), "the late age is the least" );
    is( $stratum->{noc}, scalar(@in), "the number of occurrences is that of occs/list" );
    
    # Every stratum has a name. The occurrences without one were returned as a stratum
    # with no name.
    
    all_ok( \@strata, sub { $_[0]{sgr} || $_[0]{sfm} || $_[0]{smb} }, "every stratum has a name" );
    
    # The orders by age use the ages of each stratum. They used those of an arbitrary
    # collection in it.
    
    foreach my $order ( [ 'max_ma', 'eag', -1 ], [ 'max_ma.asc', 'eag', 1 ],
			[ 'min_ma', 'lag', -1 ], [ 'min_ma.asc', 'lag', 1 ] )
    {
	my ($value, $field, $sign) = @$order;
	
	my @r = $T->fetch_records("/occs/strata.json?base_name=$TAXON&order=$value",
				  "order=$value");
	
	ok( @r > 1 && ! grep( { ($r[$_]{$field} - $r[$_-1]{$field}) * $sign < 0 } 1..$#r ),
	    "order=$value orders the strata by '$field'" );
    }
    
    my @by_occs = $T->fetch_records("/occs/strata.json?base_name=$TAXON&order=n_occs",
				    "order=n_occs");
    
    ok( @by_occs > 1 && ! grep( { $by_occs[$_]{noc} > $by_occs[$_-1]{noc} } 1..$#by_occs ),
	"order=n_occs orders the strata by the number of occurrences" );
};


# Check the errors for bad parameters.

subtest 'bad parameters' => sub {
    
    my @cases = ( [ "strata/list.json", '400', qr{must specify|parameter}i, "no selector" ],
		  [ "strata/list.json?name=Brule&foo=bar", '400', qr{parameter 'foo'}i,
		    "unknown parameter" ],
		  [ "strata/list.json?name=Brule&rank=foo", '400', qr{rank}i, "bad rank" ],
		  [ "strata/list.json?lngmin=0&latmin=0&latmax=10", '400', qr{lngmax}i,
		    "lngmin without lngmax" ],
		  [ "strata/auto.json?name=Hell&rank=foo", '400', qr{rank}i, "bad auto rank" ],
		  [ "strata/auto.json", '400', qr{must specify}i, "no name" ] );
    
    foreach my $c ( @cases )
    {
	my ($url, $code, $error, $label) = @$c;
	
	$T->fetch_nocheck("/$url", $label);
	
	$T->ok_response_code($code, "$label gets a $code response");
	$T->ok_error_like($error, "$label gets the proper error") if $error;
    }
};


# Check that a name that matches nothing gives no records, rather than an error.

subtest 'empty result' => sub {
    
    my @r = fetch_any("/strata/list.json?name=Foobarbazia", "empty");
    
    is( scalar(@r), 0, "a name that matches nothing gives no strata" );
    $T->ok_response_code('200', "and a 200 response");
    
    my @a = fetch_any("/strata/auto.json?name=Foobarbazia", "empty auto");
    
    is( scalar(@a), 0, "strata/auto gives none either" );
};
