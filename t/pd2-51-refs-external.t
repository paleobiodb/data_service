# -*- mode: cperl -*-
#
# PBDB 1.2
# --------
#
# The purpose of this file is to test the operation /data1.2/refs/matchext all the way
# through a query to an external source (Crossref). The results are not checked in
# detail, since they depend on the external source; each request must simply return at
# least one matching record.
#
# Added by Claude under the guidance of Michael McClennen.
#
# These tests are in a file of their own, so that they can be run again easily if the
# external source returns an error or does not respond in time. The parameter checks of
# refs/matchext, which do not query the external source, are tested in pd2-50-refs.t.

use strict;

use Test::More tests => 3;

use lib qw(lib ../lib t);

use Tester;


# Use the following values in the tests. If these ever become unsuitable, they can be
# replaced with other values here.

my $DOI = '10.1017/s0094837300016134';	# Foote and Raup 1996, Paleobiology
my $AUTHOR = 'Foote';
my $TITLE = 'Fossil preservation and the stratigraphic ranges of taxa';
my $PUBYR = '1996';

# Start by creating an instance of the Tester class, with which to conduct the
# following tests. The external source may be slow, so allow plenty of time.

my $T = Tester->new({ prefix => 'data1.2', timeout => 120 });


# Check a query by DOI. The record with that DOI must be returned.

subtest 'by DOI' => sub {
    
    my @r = $T->fetch_records("/refs/matchext.json?ref_doi=$DOI&vocab=pbdb", "matchext by DOI");
    
    ok( @r, "the external source returned at least one record" ) || return;
    ok( grep( { lc($_->{doi} // '') eq lc $DOI } @r ), "including the one with that DOI" );
};


# Check a query by author, title, and year.

subtest 'by author, title, and year' => sub {
    
    my @r = $T->fetch_records("/refs/matchext.json?ref_author=$AUTHOR&ref_title=$TITLE" .
			      "&ref_pubyr=$PUBYR&vocab=pbdb", "matchext by attributes");
    
    ok( @r, "the external source returned at least one record" );
};


# Check the block 'source', which reports where each record came from.

subtest 'show=source' => sub {
    
    my @r = $T->fetch_records("/refs/matchext.json?ref_doi=$DOI&show=source&vocab=pbdb",
			      "matchext show=source");
    
    ok( @r, "the external source returned at least one record" ) || return;
    like( $r[0]{source} // '', qr{crossref}i, "the source is reported" );
};
