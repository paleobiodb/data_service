# -*- mode: cperl -*-
#
# PBDB 1.1
# --------
#
# The purpose of this file is to test the operations /data1.1/occs/single, occs/refs and
# occs/taxa, which now run the data1.2 code (data1.1 rework).
#
# Added by Claude under the guidance of Michael McClennen.
#
# These tests run against the live data, so they compare the operations with each other
# and with data1.2 rather than checking exact values. Each subtest fetches everything it
# needs, and does not depend on the others.

use strict;

use Test::More tests => 8;

use lib qw(lib ../lib t);

use Tester;


# Use the following values in the tests. If these ever become unsuitable, they can be
# replaced with other values here.

my $OCC = 913939;			# an occurrence of a new species
my $COLL = 113371;			# its collection, which has many occurrences
my $DOC_BASE = 'Cetacea';		# the documentation example: an order with many
my $DOC_INTERVAL = 'Miocene';		# occurrences in this interval
my $GENUS = 'Felis';			# a genus with many occurrences
my $ORDER = 'Carnivora';		# an order with many families

# Start by creating instances of the Tester class, for data1.1 and data1.2.

my $T = Tester->new({ prefix => 'data1.1' });
my $T2 = Tester->new({ prefix => 'data1.2' });


# Check occs/single: it gives the same record as occs/list, and an empty result for an
# identifier that is not found.

subtest 'occs/single' => sub {
    
    my $show = 'loc,time,phylo,coords,ident,paleoloc';
    
    my ($r) = $T->fetch_records("/occs/single.json?id=$OCC&show=$show", "single");
    my ($l) = $T->fetch_records("/occs/list.json?id=$OCC&show=$show", "list");
    
    is_deeply( $r, $l, "the same record as occs/list" );
    ok( $r->{pm1} && defined $r->{pln}, "show=paleoloc gives paleocoordinates" );
    
    my $response = $T->fetch_nocheck("/occs/single.json?id=999999999", "missing");
    
    $T->ok_response_code('200', "an unknown identifier gets a 200 response");
    $T->ok_no_records($response, "with no records");
};


# Check occs/refs: the references of the selected occurrences, as in data1.2.

subtest 'occs/refs' => sub {
    
    my @r = $T->fetch_records("/occs/refs.json?base_name=$GENUS&interval=Pliocene", "refs");
    my @r2 = $T2->fetch_records("/occs/refs.json?base_name=$GENUS&interval=Pliocene" .
				"&ref_type=occs&timerule=buffer&extids=no", "1.2 refs");
    
    ok( @r, "references are found" );
    ok( ! grep( { $_->{rtp} ne 'occ' } @r ), "they are occurrence references" );
    ok( @r >= @r2, "at least those data1.2 finds with its default buffer" );
    
    my @a = $T->fetch_records("/occs/refs.json?base_name=Canidae&author=Tedford", "author");
    
    ok( @a && ! grep( { join(' ', $_->{al1} // '', $_->{al2} // '', $_->{oau} // '') !~ /Tedford/ }
		      @a ), "author selects the references of that author" );
    
    my @p = $T->fetch_records("/occs/refs.json?base_name=Canidae&primary=Tedford", "primary");
    
    ok( @p && @p < @a && ! grep( { $_->{al1} ne 'Tedford' } @p ),
	"primary selects those of which that author is the first" );
    
    $T->fetch_records("/occs/refs.json?base_name=$GENUS&min_ma=2&count&limit=5", "min_ma");
    my $with_min = $T->get_meta('last', 'records_found');
    $T->fetch_records("/occs/refs.json?base_name=$GENUS&count&limit=5", "no min_ma");
    my $without = $T->get_meta('last', 'records_found');
    
    cmp_ok( $with_min, '<', $without, "min_ma alone selects fewer references" );
};


# Check the RIS format of occs/refs: the comments are always given, as in data1.1.

subtest 'occs/refs ris' => sub {
    
    my $response = $T->fetch_url("/occs/refs.ris?base_name=$DOC_BASE&interval=$DOC_INTERVAL" .
				 "&textresult", "ris: response OK") || return;
    my $content = $response->content;
    
    ok( $content =~ /^TY  - /m, "the references have a type line" );
    ok( $content =~ /^N1  - /m, "comments are given" );
    ok( $content =~ /^A2  - /m, "editors are given" );
};


# Check occs/taxa with 'rank=ident' (the default) and 'rank=exact': each record is an
# identified name, and the counts add up to the number of occurrences.

subtest 'occs/taxa ident' => sub {
    
    my @occs = $T->fetch_records("/occs/list.json?coll_id=$COLL&show=ident", "occurrences");
    my @ident = $T->fetch_records("/occs/taxa.json?coll_id=$COLL", "ident");
    my @exact = $T->fetch_records("/occs/taxa.json?coll_id=$COLL&rank=exact", "exact");
    
    my $sum = 0; $sum += $_->{rct} foreach @ident;
    
    ok( @ident, "names are found" );
    is( $sum, scalar(@occs), "the counts add up to the number of occurrences" );
    
    my %names = map { join(' ', grep { defined && $_ ne '' } $_->{idt},
			   ($_->{idf} ? "($_->{idf})" : ()), $_->{ids}) => 1 } @occs;
    
    ok( ! grep( { ! $names{$_->{nam}} } @ident ), "each name is an identification" );
    
    my @names = map { $_->{nam} } @ident;
    
    is_deeply( \@names, [ sort { lc $a cmp lc $b } @names ], "they are sorted by name" );
    ok( @exact >= @ident, "rank=exact gives at least as many names" );
    ok( grep( { $_->{nam} =~ /n\. sp\./ } @exact ), "including the qualifiers" );
};


# Check occs/taxa with 'rank=taxon' and 'rank=synonym', and the call of
# kreidefossilien.de.

subtest 'occs/taxa taxon' => sub {
    
    my @taxon = $T->fetch_records("/occs/taxa.json?coll_id=$COLL&rank=taxon", "taxon");
    my @syn = $T->fetch_records("/occs/taxa.json?coll_id=$COLL&markrefs&order=hierarchy" .
				"&rank=synonym&show=attr,img,phylo", "synonym");
    
    ok( @taxon && ! grep( { $_->{oid} !~ /^\d+$/ || ! $_->{rct} } @taxon ),
	"rank=taxon gives taxa with counts" );
    ok( @syn && @syn <= @taxon, "rank=synonym gives no more taxa" );
    ok( ! grep( { $_->{snr} } @syn ), "and none of them is a junior synonym" );
    ok( grep( { $_->{att} && $_->{phl} } @syn ), "show=attr,phylo gives their fields" );
};


# Check occs/taxa with a taxonomic rank, which crashed in data1.1 for 'genus' and
# 'species'. The occurrences with no taxon at that rank are counted in one record.

subtest 'occs/taxa rank' => sub {
    
    my @occs = $T->fetch_records("/occs/list.json?base_name=$ORDER&interval=Pliocene&count&limit=1",
				 "occurrences");
    my $total = $T->get_meta('last', 'records_found');
    
    my @fam = $T->fetch_records("/occs/taxa.json?base_name=$ORDER&interval=Pliocene&rank=family",
				"family");
    
    my $sum = 0; $sum += $_->{rct} foreach @fam;
    
    ok( grep( { $_->{rnk} eq '9' } @fam ), "rank=family gives families" );
    is( $sum, $total, "the counts add up to the number of occurrences" );
    ok( @fam && ! defined $fam[0]{nam} && $fam[0]{rct}, "the first record counts the rest" );
    
    my @genera = $T->fetch_records("/occs/taxa.json?base_name=$GENUS&rank=genus", "genus");
    
    ok( @genera && ! grep( { defined $_->{rnk} && $_->{rnk} ne '5' } @genera ),
	"rank=genus gives genera" );
};


# Check the order of occs/taxa, and 'limit', 'offset' and 'count'.

subtest 'occs/taxa order' => sub {
    
    my @r = $T->fetch_records("/occs/taxa.json?coll_id=$COLL&rank=taxon&order=rank", "rank");
    my @counts = map { $_->{rct} } @r;
    
    is_deeply( \@counts, [ sort { $b <=> $a } @counts ], "order=rank sorts by count, largest first" );
    
    my @all = $T->fetch_records("/occs/taxa.json?coll_id=$COLL", "all");
    my @first = $T->fetch_records("/occs/taxa.json?coll_id=$COLL&limit=5&offset=5&count", "page");
    
    is( $T->get_meta('last', 'records_found'), scalar(@all), "count gives the number of names" );
    is_deeply( [ map { $_->{nam} } @first ], [ map { $_->{nam} } @all[5..9] ],
	       "limit and offset give a page of the names" );
};


# Check the text format of the documentation example.

subtest 'occs/taxa text' => sub {
    
    my $response = $T->fetch_url("/occs/taxa.txt?base_name=$DOC_BASE&interval=$DOC_INTERVAL",
				 "txt: response OK") || return;
    
    my ($header) = split /\r?\n/, $response->content;
    
    is( $header, '"taxon_no","orig_no","record_type","associated_records","rank","taxon_name",' .
	'"common_name","status","parent_no","senior_no","reference_no","is_extant"',
	"the header has the data1.1 fields" );
};
