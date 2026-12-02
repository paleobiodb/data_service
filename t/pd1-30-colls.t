# -*- mode: cperl -*-
#
# PBDB 1.1
# --------
#
# The purpose of this file is to test the operations /data1.1/colls/list and
# /data1.1/occs/list, which select collections and occurrences by location.
#
# Added by Claude under the guidance of Michael McClennen.
#
# These tests run against the live data, so they check that the results are consistent
# with each other rather than checking exact counts. Each subtest fetches everything it
# needs, and does not depend on the others.

use strict;

use Test::More tests => 2;

use lib qw(lib ../lib t);

use Tester;


# A bounding box with many collections, and the same area as a geometry in WKT format.

my $BOX = "lngmin=-130&lngmax=-60&latmin=20&latmax=55";
my $LOC = "POLYGON((-130 20,-60 20,-60 55,-130 55,-130 20))";

# Start by creating an instance of the Tester class, with which to conduct the
# following tests.

my $T = Tester->new({ prefix => 'data1.1' });


# Check the parameter 'loc' of colls/list and occs/list. Its value was put into the query
# as given, so that any value could change the query, and one that was not a geometry got
# a 500 response.

subtest 'loc' => sub {
    
    foreach my $op ( 'colls/list', 'occs/list' )
    {
	$T->fetch_records("/$op.json?$BOX&rowcount&limit=1", "$op box");
	my $by_box = $T->get_meta('last', 'records_found');
	
	$T->fetch_records("/$op.json?loc=$LOC&rowcount&limit=1", "$op loc");
	my $by_loc = $T->get_meta('last', 'records_found');
	
	ok( $by_box > 0, "$op: the box selects records" );
	is( $by_loc, $by_box, "$op: loc selects the same number as the equivalent box" );
	
	$T->fetch_nocheck("/$op.json?loc=x%27&limit=1", "$op bad loc");
	$T->ok_response_code('400', "$op: a value of 'loc' that is not a geometry gets a 400 response");
	$T->ok_error_like(qr{loc}, "$op: with the proper error");
	
	$T->fetch_nocheck("/$op.json?loc=POLYGON((0 0%27)&limit=1", "$op loc with a quote");
	$T->ok_response_code('200', "$op: a value with a quote is quoted, and selects nothing");
    }
};


# Check that the records selected by 'loc' lie within it.

subtest 'loc records' => sub {
    
    my @r = $T->fetch_records("/colls/list.json?loc=$LOC&limit=50", "colls/list loc");
    
    ok( @r && ! grep( { $_->{lng} < -130 || $_->{lng} > -60 || $_->{lat} < 20 || $_->{lat} > 55 } @r ),
	"the collections lie within the geometry" );
};
