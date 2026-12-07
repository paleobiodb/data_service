# -*- mode: cperl -*-
#
# PBDB 1.1
# --------
#
# The purpose of this file is to test the operations /data1.1/colls/list, colls/single,
# colls/summary and colls/refs, which now run the data1.2 code (data1.1 rework).
#
# Added by Claude under the guidance of Michael McClennen.
#
# These tests run against the live data, so they compare data1.1 with data1.2 rather
# than checking exact values. Each subtest fetches everything it needs, and does not
# depend on the others.

use strict;

use Test::More tests => 8;

use lib qw(lib ../lib t);

use Tester;


# Use the following values in the tests. If these ever become unsuitable, they can be
# replaced with other values here.

my $COLL = 113371;			# a collection with secondary references
my $DOC_BASE = 'Cetacea';		# the documentation example: an order with many
my $DOC_INTERVAL = 'Miocene';		# collections in this interval, some of which
					# are subsets of other collections
my $BOX = "latmin=47&latmax=55&lngmin=5&lngmax=15";
my $BIG_BOX = "lngmin=-120&lngmax=-80&latmin=30&latmax=50";

# The call of kreidefossilien.de, which failed in data1.1 because of 'paleoloc'.

my $KREIDE = "ident=all&interval=Cretaceous&$BOX&limit=500&markrefs&order=earlyage" .
    "&show=attr,bin,crmod,entname,geo,lith,lithext,loc,paleoloc,prot,ref,rem,strat,stratext,time";

# The header of the documentation example in text.

my @DOC_HEADER = qw(collection_no record_type formation lng lat llp collection_name
		    collection_subset n_occs early_interval late_interval reference_no
		    primary_reference cc state county geogscale early_age late_age cx_int_no
		    early_int_no late_int_no);

# Start by creating instances of the Tester class, for data1.1 and data1.2.

my $T = Tester->new({ prefix => 'data1.1' });
my $T2 = Tester->new({ prefix => 'data1.2' });


# Check the call of kreidefossilien.de.

subtest 'kreidefossilien.de call' => sub {
    
    my @r = $T->fetch_records("/colls/list.json?$KREIDE", "kreide");
    
    ok( @r > 10, "collections are found" ) || return;
    
    foreach my $key ( qw(oid nam lng lat prc oei rid att pby lv1 lv2 lv3 pm1 pln pla cc2 gsc
			 sfm ldc lt1 env eag lag cxi ein lin ref dcr ath) )
    {
	ok( grep( { defined $_->{$key} && $_->{$key} ne '' } @r ), "field '$key'" );
    }
    
    my @ages = map { $_->{eag} } @r;
    
    is_deeply( \@ages, [ sort { $b <=> $a } @ages ], "order=earlyage sorts oldest first" );
};


# Check the fields of a collection against data1.2: the coordinate code, the collection
# subset, and the references.

subtest 'fields' => sub {
    
    my @r = $T->fetch_records("/colls/list.txt?base_name=$DOC_BASE&interval=$DOC_INTERVAL" .
			      "&show=loc", "doc", { type => 'text' });
    my $ids = join(',', map { $_->{collection_no} } @r[0..199]);
    
    my @r2 = $T2->fetch_records("/colls/list.json?coll_id=$ids&show=loc,secref&extids=no",
				"1.2 doc");
    my @p2 = $T2->fetch_records("/colls/list.json?coll_id=$ids&show=loc&vocab=pbdb",
				"1.2 doc pbdb");
    
    my %r2 = map { $_->{oid} => $_ } @r2;
    my %p2 = map { $_->{collection_no} => $_ } @p2;
    my @checked = grep { $r2{$_->{collection_no}} } @r;
    
    is( scalar(@checked), 200, "data1.2 gives the same collections" );
    
    # The code 'llp' is built from the basis and precision of the coordinates.
    
    my %BASIS = ( 'stated in text' => 'T', 'based on nearby landmark' => 'L',
		  'based on political unit' => 'P', 'estimated from map' => 'M',
		  'unpublished field data' => 'U', '' => '_' );
    my %PREC = ( degrees => 'D', minutes => 'M', seconds => 'S', '' => '_',
		 map { $_ => $_ } 1..8 );
    
    my @bad_prc = grep { my $p = $p2{$_->{collection_no}};
			 $_->{llp} ne $BASIS{$p->{latlng_basis} // ''} . $PREC{$p->{latlng_precision} // ''} }
	@checked;
    
    ok( ! @bad_prc, "'llp' is the code for the basis and precision of the coordinates" ) ||
	diag("    for example $bad_prc[0]{collection_no}: '$bad_prc[0]{llp}'");
    
    my @bad_sub = grep { ($_->{collection_subset} // '') ne ($r2{$_->{collection_no}}{ctno} // '') }
	@checked;
    
    ok( ! @bad_sub, "'collection_subset' is the container collection" );
    ok( grep( { $_->{collection_subset} } @checked ), "which some collections have" );
    
    my @bad_ref = grep { my $first = (split /, /, $_->{reference_no})[0];
			 $first ne $r2{$_->{collection_no}}{rid} } @checked;
    
    ok( ! @bad_ref, "the primary reference comes first in 'reference_no'" );
    ok( grep( { $_->{reference_no} =~ /,/ } @checked ), "followed by the others" );
};


# Check colls/single: it gives the same record as colls/list, including 'paleoloc', and an
# empty result for an identifier that is not found.

subtest 'colls/single' => sub {
    
    my $show = 'loc,time,strat,paleoloc,attr';
    
    my ($r) = $T->fetch_records("/colls/single.json?id=$COLL&show=$show", "single");
    my ($l) = $T->fetch_records("/colls/list.json?id=$COLL&show=$show", "list");
    
    is_deeply( $r, $l, "the same record as colls/list" );
    ok( $r->{pm1} && defined $r->{pln}, "show=paleoloc gives paleocoordinates" );
    ok( $r->{att} && $r->{pby}, "show=attr gives the attribution" );
    
    my $response = $T->fetch_nocheck("/colls/single.json?id=999999999", "missing");
    
    $T->ok_response_code('200', "an unknown identifier gets a 200 response");
    $T->ok_no_records($response, "with no records");
};


# Check the parameters and the order of colls/list.

subtest 'colls/list parameters' => sub {
    
    my @r = $T->fetch_records("/colls/list.json?formation=Daohugou&limit=20", "formation");
    my @ids = map { $_->{oid} } @r;
    
    ok( @r, "formation selects collections" );
    is_deeply( \@ids, [ sort { $a <=> $b } @ids ], "the default order is by identifier" );
    
    my $response = $T->fetch_url("/colls/list.json?formation=Daohugou&order=plate&limit=5",
				 "plate: response OK");
    
    $T->ok_warning_like($response, qr{plate}, "order=plate gets a warning");
    
    @r = $T->fetch_records("/colls/list.json?base_name=Canis&created_after=2015-01-01&show=crmod" .
			   "&limit=50", "created_after");
    
    ok( @r && ! grep( { $_->{dcr} lt '2015-01-01' } @r ), "created_after selects by date" );
    
    @r = $T->fetch_records("/colls/list.json?id=$COLL&show=bin,rem", "bin,rem");
    
    ok( $r[0]{lv1} && $r[0]{lv2} && $r[0]{lv3}, "show=bin gives the cluster identifiers" );
};


# Check colls/summary: the same clusters as data1.2, with their levels.

subtest 'colls/summary' => sub {
    
    my @r = $T->fetch_records("/colls/summary.json?$BIG_BOX&level=2&show=ext,time", "summary");
    my @r2 = $T2->fetch_records("/colls/summary.json?$BIG_BOX&level=2&timerule=buffer&extids=no",
				"1.2 summary");
    
    ok( @r, "clusters are found" ) || return;
    is_deeply( [ sort map { $_->{oid} } @r ], [ sort map { $_->{oid} } @r2 ],
	       "the same clusters as data1.2" );
    
    foreach my $key ( qw(lv1 nco noc lng lat lg1 lg2 la1 la2 eag lag cxi ein lin) )
    {
	ok( grep( { defined $_->{$key} && $_->{$key} ne '' } @r ), "field '$key'" );
    }
};


# Check colls/refs: the primary and secondary references of the collections.

subtest 'colls/refs' => sub {
    
    my @r = $T->fetch_records("/colls/refs.json?id=$COLL", "refs by id");
    my @prim = $T2->fetch_records("/colls/refs.json?coll_id=$COLL&extids=no", "1.2 primary");
    
    ok( @r > 1, "references are found for a collection" );
    ok( ! grep( { $_->{rtp} !~ /^(prim|coll)$/ } @r ), "they are collection references" );
    
    my %prim = map { $_->{oid} => 1 } @prim;
    
    is_deeply( [ sort map { $_->{oid} } grep { $_->{rtp} eq 'prim' } @r ], [ sort keys %prim ],
	       "the primary ones are those of data1.2" );
};


# Check the RIS format of colls/refs: the comments are always given, as in data1.1.

subtest 'colls/refs ris' => sub {
    
    my $response = $T->fetch_url("/colls/refs.ris?base_name=$DOC_BASE&interval=$DOC_INTERVAL" .
				 "&textresult", "ris: response OK") || return;
    my $content = $response->content;
    
    ok( $content =~ /^TY  - /m, "the references have a type line" );
    ok( $content =~ /^N1  - /m, "comments are given" );
};


# Check the text format of the documentation example.

subtest 'text' => sub {
    
    my $response = $T->fetch_url("/colls/list.txt?base_name=$DOC_BASE&interval=$DOC_INTERVAL" .
				 "&show=ref,loc,time", "txt: response OK") || return;
    
    my ($header) = split /\r?\n/, $response->content;
    my @fields = map { s/"//gr } split /,/, $header;
    
    is_deeply( \@fields, \@DOC_HEADER, "the header has the data1.1 fields" );
};
