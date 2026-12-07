# -*- mode: cperl -*-
#
# PBDB 1.1
# --------
#
# The purpose of this file is to test the operation /data1.1/taxa/list, which now runs
# the data1.2 code (data1.1 rework). The output must keep the data1.1 form that the
# clients of data1.1 rely on, and the parameters must keep their data1.1 meaning.
#
# Added by Claude under the guidance of Michael McClennen.
#
# These tests run against the live data, so they compare data1.1 with data1.2 rather
# than checking exact values. Each subtest fetches everything it needs, and does not
# depend on the others.

use strict;

use Test::More tests => 9;

use lib qw(lib ../lib t);

use Tester;


# Use the following taxa in the tests. If these ever become unsuitable, they can be
# replaced with other values here.

my $GENUS = 'Canis';			# a genus with synonyms, invalid names, and species
my $GENUS_2 = 'Felis';			# another genus in the same order
my $FAMILY = 'Dascillidae';		# a family
my $SPECIES = 'Tyrannosaurus rex';	# a species
my $JUNIOR = 'Pachycyon';		# a junior synonym of $GENUS
my $VARIANT = 'Canis dirus';		# a name that is not the current spelling
my $IMMPAR_CHILD = 'Thos terblanchei';	# a species whose immediate parent is a junior
					# synonym, not the senior parent
my $MISSING = 'Xyzzyus fooi';		# a name that is not in the database

# The fields of the text header, for the basic block and 'show=app'.

my @TXT_HEADER = qw(taxon_no orig_no record_type associated_records rank taxon_name
		    common_name status parent_no senior_no reference_no is_extant
		    firstapp_ea firstapp_la lastapp_ea lastapp_la);

# Start by creating instances of the Tester class, for data1.1 and data1.2.

my $T = Tester->new({ prefix => 'data1.1' });
my $T2 = Tester->new({ prefix => 'data1.2' });


# Return the names in the records fetched by the specified URL, as a hash.

sub fetch_names {
    
    my ($tester, $url, $label) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    my @r = $tester->fetch_records($url, $label);
    
    return map { ($_->{nam} // $_->{taxon_name}) => $_ } @r;
}


# Check the calls that clients make: all the parents of a name in the pbdb vocabulary,
# and the species of a genus. Every value must be a JSON string, as in data1.1.

subtest 'client calls' => sub {
    
    my %parents = fetch_names($T, "/taxa/list.json?name=$SPECIES&rel=all_parents&vocab=pbdb",
			      "all_parents vocab=pbdb");
    my %parents2 = fetch_names($T2, "/taxa/list.json?name=$SPECIES&rel=all_parents", "1.2");
    
    # Data1.1 leaves out the root of the tree, which has no parent.
    
    my @roots = grep { ! $parents2{$_}{par} } keys %parents2;
    delete $parents2{$_} foreach @roots;
    
    ok( keys %parents > 10, "rel=all_parents finds the parents" );
    ok( @roots == 1 && ! $parents{$roots[0]}, "but not the root of the tree" );
    is_deeply( [ sort keys %parents ], [ sort keys %parents2 ], "the same ones as data1.2" );
    
    my ($r) = grep { $_->{taxon_name} eq $SPECIES } values %parents;
    
    ok( $r && $r->{taxon_no} =~ /^\d+$/ && $r->{rank} eq 'species' && $r->{record_type} eq 'taxon',
	"the record of '$SPECIES' has the data1.1 pbdb fields" );
    
    my $response = $T->fetch_url("/taxa/list.json?name=$GENUS&rank=species",
				 "name and rank: response OK");
    
    my $content = $response ? $response->content : '';
    $content =~ s/"elapsed_time":[0-9.e-]+,?//;
    
    ok( $content !~ qr{ " : \s* -? [0-9] }xs, "every value is a string" );
    ok( $content =~ qr{ "records" : \s* \[ \s* \] }xs, "a genus is not a species" );
};


# Check the relationships.

subtest 'rel' => sub {
    
    my %synonyms = fetch_names($T, "/taxa/list.json?name=$GENUS&rel=synonyms", "synonyms");
    
    ok( $synonyms{$GENUS} && $synonyms{$JUNIOR}, "rel=synonyms gives the senior and junior synonyms" );
    
    my %children = fetch_names($T, "/taxa/list.json?name=$GENUS&rel=children", "children");
    my %children2 = fetch_names($T2, "/taxa/list.json?name=$GENUS&rel=children" .
				"&taxon_status=valid", "1.2 children");
    
    ok( keys %children > 10, "rel=children finds children" );
    is_deeply( [ sort keys %children ], [ sort keys %children2 ], "the valid children in data1.2" );
    
    my %all = fetch_names($T, "/taxa/list.json?name=$GENUS&rel=all_children", "all_children");
    my %base = fetch_names($T, "/taxa/list.json?base_name=$GENUS", "base_name");
    
    ok( keys %all > keys %children, "rel=all_children finds more" );
    is_deeply( [ sort keys %base ], [ sort keys %all ], "base_name gives the same as rel=all_children" );
    
    my %parent = fetch_names($T, "/taxa/list.json?name=$GENUS&rel=parents", "parents");
    my %parent2 = fetch_names($T2, "/taxa/list.json?name=$GENUS&rel=parent", "1.2 parent");
    
    is_deeply( [ keys %parent ], [ keys %parent2 ], "rel=parents gives the parent" );
    
    my %common = fetch_names($T, "/taxa/list.json?name=$GENUS,$GENUS_2&rel=common_ancestor",
			     "common_ancestor");
    my %common2 = fetch_names($T2, "/taxa/list.json?name=$GENUS,$GENUS_2&rel=common", "1.2 common");
    
    ok( keys %common == 1, "rel=common_ancestor gives one taxon" );
    is_deeply( [ keys %common ], [ keys %common2 ], "the common ancestor" );
};


# Check that a name selects its current spelling but not its senior synonym, unlike
# taxa/single, and that several names can be given.

subtest 'names' => sub {
    
    my %junior = fetch_names($T, "/taxa/list.json?name=$JUNIOR", "junior synonym");
    
    ok( $junior{$JUNIOR}, "a junior synonym is selected itself" );
    ok( $junior{$JUNIOR} && $junior{$JUNIOR}{snr}, "with its senior synonym in 'snr'" );
    
    my ($v2) = $T2->fetch_records("/taxa/single.json?name=$VARIANT", "1.2 variant");
    my %variant = fetch_names($T, "/taxa/list.json?name=$VARIANT", "variant");
    
    ok( $v2 && $variant{$v2->{acn}}, "a variant selects the current spelling" );
    
    my %both = fetch_names($T, "/taxa/list.json?name=$GENUS,$GENUS_2", "two names");
    
    ok( $both{$GENUS} && $both{$GENUS_2}, "two names select two taxa" );
    
    my $response = $T->fetch_nocheck("/taxa/list.json?name=$MISSING", "missing name");
    
    $T->ok_response_code('200', "a name that is not found gets a 200 response");
    $T->ok_no_records($response, "with no records");
};


# Check the parameter 'status' and the field 'snr'.

subtest 'status' => sub {
    
    my %valid = fetch_names($T, "/taxa/list.json?base_name=$GENUS", "default status");
    my %senior = fetch_names($T, "/taxa/list.json?base_name=$GENUS&status=senior", "senior");
    my %invalid = fetch_names($T, "/taxa/list.json?base_name=$GENUS&status=invalid", "invalid");
    my %all = fetch_names($T, "/taxa/list.json?base_name=$GENUS&status=all", "all");
    
    ok( keys %invalid, "status=invalid finds invalid names" );
    ok( ! grep( { $valid{$_} } keys %invalid ), "which are not selected by default" );
    is( scalar(keys %all), scalar(keys %valid) + scalar(keys %invalid),
	"status=all selects both" );
    
    ok( ! grep( { $_->{sta} ne 'belongs to' } values %senior ),
	"status=senior selects only accepted names" );
    
    # The field 'snr' is given only for junior synonyms and replaced names.
    
    my @bad = grep { ($_->{snr} ? 1 : 0) != ($_->{sta} =~ /synonym of|replaced by/ ? 1 : 0) }
	values %all;
    
    ok( ! @bad, "'snr' is given exactly for synonyms and replaced names" ) ||
	diag("    for example '$bad[0]{nam}': '$bad[0]{sta}'");
};


# Check that 'par' is the immediate parent, as in data1.1, even if that is a junior
# synonym.

subtest 'parent' => sub {
    
    my ($r) = $T->fetch_records("/taxa/list.json?name=$IMMPAR_CHILD", "list");
    my ($ip) = $T2->fetch_records("/taxa/list.json?name=$IMMPAR_CHILD&rel=immpar&extids=no",
				  "1.2 immpar");
    my ($sp) = $T2->fetch_records("/taxa/list.json?name=$IMMPAR_CHILD&rel=senpar&extids=no",
				  "1.2 senpar");
    
    isnt( $ip->{oid}, $sp->{oid}, "the immediate and senior parents differ" );
    is( $r->{par}, $ip->{oid}, "'par' is the immediate parent" );
};


# Check the filters, the order, and the special parameters 'limit', 'offset' and
# 'count'.

subtest 'filters and order' => sub {
    
    my @r = $T->fetch_records("/taxa/list.json?base_name=$GENUS&rank=species&extant=yes&show=size",
			      "rank and extant");
    
    ok( @r && ! grep( { $_->{rnk} ne '3' || $_->{ext} ne '1' } @r ),
	"rank and extant select extant species" );
    
    my @sizes = map { $_->{siz} } @r;
    
    is_deeply( \@sizes, [ sort { $b <=> $a } @sizes ], "they are sorted by size, largest first" );
    
    my @first = $T->fetch_records("/taxa/list.json?base_name=$GENUS&rank=species&count&limit=5",
				  "count and limit");
    my $found = $T->get_meta('last', 'records_found');
    
    is( scalar(@first), 5, "limit=5 gives five records" );
    cmp_ok( $found, '>', 5, "count gives the number found" );
    
    my @next = $T->fetch_records("/taxa/list.json?base_name=$GENUS&rank=species&limit=5&offset=5",
				 "offset");
    
    ok( @next == 5 && ! grep( { my $n = $_->{nam}; grep { $_->{nam} eq $n } @first } @next ),
	"offset=5 gives the next five" );
};


# Check the 'show' values. Values that data1.1 does not accept get a warning, even if
# data1.2 accepts them. With a list, 'nav' gives the parent, classification and counts.

subtest 'show' => sub {
    
    my $response = $T->fetch_url("/taxa/list.json?name=$GENUS&show=attr,class",
				 "show=attr,class: response OK");
    
    $T->ok_warning_like($response, qr{class}, "show=class gets a warning");
    
    my ($r) = $T->extract_records($response, "show=attr,class: extract records");
    
    ok( $r->{att} && ! defined $r->{cll}, "show=attr,class gives the attribution only" );
    
    ($r) = $T->fetch_records("/taxa/list.json?name=$GENUS&show=nav", "show=nav");
    
    foreach my $key ( qw(prl prr kgn kgl phn phl phc cln cll clc odn odl odc fmn fml fmc gnc) )
    {
	ok( defined $r->{$key} && $r->{$key} ne '', "show=nav field '$key'" );
    }
    
    ok( ! defined $r->{chl}, "but no lists of subtaxa" );
};


# Check the text formats.

subtest 'text' => sub {
    
    my $response = $T->fetch_url("/taxa/list.txt?name=$GENUS&rank=species&rel=all_children" .
				 "&show=app&status=senior&limit=5", "txt: response OK") || return;
    
    my ($header) = split /\r?\n/, $response->content;
    my @fields = map { s/"//gr } split /,/, $header;
    
    is_deeply( \@fields, \@TXT_HEADER, "the header has the data1.1 fields" );
    
    my @r = $T->extract_records($response, "txt: extract records", { type => 'text' });
    
    ok( @r == 5 && ! grep( { $_->{rank} ne 'species' || $_->{status} ne 'belongs to' } @r ),
	"txt: the records are accepted species" );
};


# Check a family with 'show=phylo': the classification, with the kingdom.

subtest 'phylo' => sub {
    
    my ($r) = $T->fetch_records("/taxa/list.json?name=$FAMILY&show=phylo", "show=phylo");
    
    ok( $r->{kgl} && $r->{phl} && $r->{cll} && $r->{odl} && $r->{fml},
	"show=phylo gives the classification, with the kingdom" );
};
