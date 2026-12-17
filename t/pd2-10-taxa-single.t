# -*- mode: cperl -*-
#
# PBDB 1.2
# --------
#
# The purpose of this file is to test the operation /data1.2/taxa/single, which returns
# a single taxonomic name, including its parameters, output formats and blocks, and the
# special parameters.
#
# Added by Claude under the guidance of Michael McClennen, to replace
# pb2-10-taxa-single.t.
#
# These tests run against the live data, so they check that the results are consistent
# with each other and with taxa/list rather than checking exact counts. Each subtest
# fetches everything it needs, and does not depend on the others. The thumbnail images
# of taxa (taxa/thumb) are tested here too.

use strict;

use feature 'unicode_strings';

use Test::More tests => 18;

use lib qw(lib ../lib t);

use Tester;


# Use the following taxa in the tests. If these ever become unsuitable, they can be
# replaced with other values here.

my $FAMILY = 'Dascillidae';		# a family with a common name and a discussion
my $FAMILY_PARENT = 'Dascilloidea';	# its parent
my $GENUS = 'Felis';			# a genus with species
my $SPECIES = 'Tyrannosaurus rex';	# a species with type, locality, and taxonomy data
my $SUBGENUS_NAME = 'Acila (Truncacila) princeps';	# a species name with a subgenus
my $ACCENTED_REF = 'Felinae';		# a taxon whose reference has accented characters,
					# and is marked with both <i> and <b> by 'markrefs'
my $JUNIOR = 'Hypsirophus';		# a junior synonym
my $SENIOR = 'Stegosaurus';		# its senior synonym
my $COMMON_NAME = 'whale';		# the common name of a taxon, in English
my $COMMON_TAXON = 'Cetacea';		# that taxon
my $EXCLUSION = 'Dinosauria^Aves';	# a taxon with a subtree excluded
my $EXCLUSION_BASE = 'Dinosauria';	# the taxon
my $HOMONYM_1 = 'Gastro:Ficus';		# two homonyms, selected by a prefix,
my $HOMONYM_2 = 'Plant:Ficus';		# which have different images

# A genus with a misspelled variant: the accepted name and its identifier, and the
# variant and its identifier.

my $VT_NAME = 'Dascillus';
my $VT_NO = '71894';
my $VT_VARNAME = 'Dascyllus';
my $VT_VARNO = '285777';

# Names with wildcards, and the patterns that the names they find must match.

my @WILDCARDS = ( [ 'T. rex', qr{^T\w+ rex$} ], [ 'Pant%rinae', qr{^Pant.*rinae$} ],
		  [ 'Panth_rinae', qr{^Panth.rinae$} ] );

# For each output block, the fields that it adds for $SPECIES in JSON output. The blocks
# 'subcounts' and 'disc' are checked with $FAMILY, and 'etbasis' with 'ecospace'.

my %BLOCK_FIELDS = ( attr => ['att'], app => ['fea', 'fla', 'lea', 'lla'],
		     common => ['nm2'], parent => ['prl'], immparent => ['prl'],
		     size => ['siz', 'exs'], class => ['kgl', 'phl', 'cll', 'odl', 'fml', 'gnl'],
		     classext => ['kgl', 'kgn', 'phl', 'phn', 'cll', 'cln', 'odl', 'odn', 'fml',
				  'fmn'],
		     genus => ['gnl'], ecospace => ['jev', 'jmo'], ttaph => ['jco'],
		     pages => ['pag'], locality => ['tlo'], type => ['tppr'],
		     seq => ['lsq', 'rsq'], img => ['img'], ref => ['ref'],
		     refattr => ['aut', 'pby'], ent => ['eni'], entname => ['ent'],
		     crmod => ['dcr', 'dmd'], full => ['att', 'fea', 'nm2', 'siz', 'phl', 'jev'] );

# Start by creating an instance of the Tester class, with which to conduct the
# following tests.

my $T = Tester->new({ prefix => 'data1.2' });

# Make sure that the test server is using the real session data, so that the names of
# people can be looked up. A test file run earlier may have left the test session data
# enabled.

# A server that is not in test mode always uses the real session data, so that the test
# files can also be run against it. [Changed by Claude under the guidance of Michael
# McClennen: the files could not be run against a server that is not in test mode.]

my $test_mode = $T->test_mode_nocheck('session_data', 'disable');

BAIL_OUT("could not deselect test session data")
    unless $test_mode || $T->has_error_like(qr{not in test mode});


# Return the first record fetched by the specified URL, or an empty hash if there is none.

sub fetch_one {
    
    my ($url, $label) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    my ($r) = $T->fetch_records($url, $label);
    
    return $r || { };
}


# Check that two records have the same fields with the same values. If not, report the
# first field that differs.

sub same_record_ok {
    
    my ($r1, $r2, $message) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    my %keys = map { $_ => 1 } keys %$r1, keys %$r2;
    my ($diff) = grep { ($r1->{$_} // '') ne ($r2->{$_} // '') } sort keys %keys;
    
    ok( ! defined $diff, $message ) ||
	diag("    they differ in '$diff': '" . ($r1->{$diff} // '') . "' and '" .
	     ($r2->{$diff} // '') . "'");
}


# Fetch a taxon by name and by identifier, using each of the parameter names. The results
# must be the record that taxa/list returns for the same name.

subtest 'name and identifier' => sub {
    
    my $r = fetch_one("/taxa/single.json?name=$FAMILY", "name");
    
    return unless $r->{oid};
    
    my ($id) = $r->{oid} =~ /(\d+)/;
    
    is( $r->{nam}, $FAMILY, "name found the taxon" );
    
    same_record_ok( fetch_one("/taxa/single.json?taxon_name=$FAMILY", "taxon_name"), $r,
		    "taxon_name finds the same record" );
    same_record_ok( fetch_one("/taxa/single.json?id=$r->{oid}", "id"), $r,
		    "id finds the same record" );
    same_record_ok( fetch_one("/taxa/single.json?taxon_id=$r->{oid}", "taxon_id"), $r,
		    "taxon_id finds the same record" );
    same_record_ok( fetch_one("/taxa/single.json?id=$id", "numeric id"), $r,
		    "a numeric id finds the same record" );
    same_record_ok( fetch_one("/taxa/list.json?name=$FAMILY", "taxa/list"), $r,
		    "taxa/list returns the same record" );
    
    # A name with a subgenus is found.
    
    my $s = fetch_one("/taxa/single.json?name=$SUBGENUS_NAME", "name with subgenus");
    
    is( $s->{nam}, $SUBGENUS_NAME, "a name with a subgenus is found" );
    
    # The parent identifier is that of the parent that taxa/list reports.
    
    my $p = fetch_one("/taxa/single.json?id=$r->{par}", "parent");
    my $lp = fetch_one("/taxa/list.json?name=$FAMILY&rel=parent", "taxa/list rel=parent");
    
    is( $p->{nam}, $FAMILY_PARENT, "the parent identifier finds the parent" );
    is( $p->{oid}, $lp->{oid}, "and it is the parent that taxa/list reports" );
};


# Check the output formats and vocabularies. The text formats must give the same values,
# and the same values as JSON with the same vocabulary.

subtest 'formats' => sub {
    
    my $url = "taxa/single.%s?name=$FAMILY&show=attr";
    
    my $json = fetch_one("/" . sprintf($url, 'json'), "json");
    
    return unless $json->{oid};
    
    my $txt = fetch_one("/" . sprintf($url, 'txt'), "txt");
    my $csv = fetch_one("/" . sprintf($url, 'csv'), "csv");
    my $tsv = fetch_one("/" . sprintf($url, 'tsv'), "tsv");
    my $json_pbdb = fetch_one("/" . sprintf($url, 'json') . "&vocab=pbdb", "json vocab=pbdb");
    my $txt_com = fetch_one("/" . sprintf($url, 'txt') . "&vocab=com", "txt vocab=com");
    
    same_record_ok( $csv, $txt, "csv gives the same values as txt" );
    same_record_ok( $tsv, $txt, "tsv gives the same values as txt" );
    
    # JSON leaves out empty fields, which the text formats include.
    
    my %txt_values = map { $_ => $txt->{$_} } grep { $txt->{$_} ne '' } keys %$txt;
    my %com_values = map { $_ => $txt_com->{$_} } grep { $txt_com->{$_} ne '' } keys %$txt_com;
    
    same_record_ok( $json_pbdb, \%txt_values, "json vocab=pbdb gives the same values as txt" );
    same_record_ok( $json, \%com_values, "txt vocab=com gives the same values as json" );
    
    # The rank is given as a name in the pbdb vocabulary, and as a number in the com
    # vocabulary.
    
    is( $txt->{taxon_rank}, 'family', "txt gives the rank as a name" );
    is( $json->{rnk}, 9, "json gives the rank as a number" );
    
    # taxa/single does not set the flag 'B', which marks the base taxa of taxa/list.
    
    unlike( $json->{flg} // '', qr{B}, "taxa/single does not set the flag 'B'" );
    
    # The XML format is disabled.
    
    $T->fetch_nocheck("/" . sprintf($url, 'xml'), "xml");
    
    $T->ok_response_code('415', "xml gets a 415 response");
};


# Check the identifiers of the forms 'txn:nnn' and 'var:nnn', numeric identifiers, and
# the parameter 'exact'. The accepted variant is returned unless a 'var' identifier is
# given, or a numeric identifier or a name with 'exact'.

subtest 'name variants' => sub {
    
    my @cases = ( [ "id=txn:$VT_NO", 'accepted' ],
		  [ "id=txn:$VT_NO&exact", 'accepted' ],
		  [ "id=var:$VT_VARNO", 'variant' ],
		  [ "id=var:$VT_VARNO&exact", 'variant' ],
		  [ "id=$VT_NO", 'accepted' ],
		  [ "id=$VT_NO&exact", 'accepted' ],
		  [ "id=$VT_VARNO", 'accepted' ],
		  [ "id=$VT_VARNO&exact", 'variant' ],
		  [ "name=$VT_NAME", 'accepted' ],
		  [ "name=$VT_NAME&exact", 'accepted' ],
		  [ "name=$VT_VARNAME", 'variant' ],
		  [ "name=$VT_VARNAME&exact", 'variant' ] );
    
    foreach my $c ( @cases )
    {
	my ($params, $expect) = @$c;
	
	my $r = fetch_one("/taxa/single.json?$params", $params);
	
	next unless $r->{oid};
	
	my $name = $expect eq 'accepted' ? $VT_NAME : $VT_VARNAME;
	my $vid = $expect eq 'accepted' ? undef : "var:$VT_VARNO";
	
	ok( $r->{nam} eq $name && $r->{oid} eq "txn:$VT_NO" && ($r->{vid} // '') eq ($vid // ''),
	    "$params returns the $expect name" ) ||
		diag("    got '$r->{nam}', oid '$r->{oid}', vid '" . ($r->{vid} // '') . "'");
    }
};


# Check that names with wildcards find a matching name, and that the one with the most
# occurrences is returned. A wildcard inside a word is not accepted.

subtest 'wildcards' => sub {
    
    foreach my $w ( @WILDCARDS )
    {
	my ($name, $pattern) = @$w;
	
	my $r = fetch_one("/taxa/single.json?name=$name", "wildcard '$name'");
	
	like( $r->{nam}, $pattern, "wildcard '$name' found a matching name" );
	
	my @matches = $T->fetch_records("/taxa/list.json?match_name=$name",
					"match_name '$name'");
	my ($most) = sort { $b->{noc} <=> $a->{noc} } @matches;
	
	is( $r->{oid}, $most->{oid}, "wildcard '$name' found the one with the most occurrences" )
	    if $most;
    }
    
    foreach my $name ( 'Pant.rinae', 'Tyrannos%rex' )
    {
	$T->fetch_nocheck("/taxa/single.json?name=$name", "inline wildcard '$name'");
	
	$T->ok_response_code('404', "inline wildcard '$name' gets a 404 response");
    }
};


# Check the lookup of common names. Without 'common', names are matched only against
# scientific names.

subtest 'common names' => sub {
    
    my $r = fetch_one("/taxa/single.json?name=$COMMON_NAME&common=EN&show=common",
		      "common=EN");
    
    is( $r->{nam}, $COMMON_TAXON, "common=EN finds the taxon with that common name" );
    is( $r->{nm2}, $COMMON_NAME, "and gives the common name" );
    
    $T->fetch_nocheck("/taxa/single.json?name=$COMMON_NAME", "without common");
    
    $T->ok_response_code('404', "without 'common', a common name gets a 404 response");
};


# Check the output blocks. With each block, the record must be the one taxa/list returns
# with the same block, and the block must add its fields.

subtest 'output blocks' => sub {
    
    my $base = fetch_one("/taxa/single.json?name=$SPECIES", "base record");
    
    return unless $base->{oid};
    
    foreach my $block ( sort keys %BLOCK_FIELDS )
    {
	my $r = fetch_one("/taxa/single.json?name=$SPECIES&show=$block", "show=$block");
	my $l = fetch_one("/taxa/list.json?name=$SPECIES&show=$block", "taxa/list show=$block");
	
	same_record_ok( $r, $l, "show=$block gives the record that taxa/list gives" );
	
	my @missing = grep { ! defined $r->{$_} || $r->{$_} eq '' } @{$BLOCK_FIELDS{$block}};
	
	ok( ! @missing, "show=$block adds its fields" ) ||
	    diag("    missing: @missing");
    }
    
    # The block 'etbasis' adds the basis of the ecospace and taphonomy values.
    
    my $e = fetch_one("/taxa/single.json?name=$SPECIES&show=ecospace,ttaph,etbasis",
		      "show=etbasis");
    
    ok( $e->{jevb} && $e->{jtpb}, "show=etbasis adds the basis fields" );
    
    # The blocks 'subcounts' and 'disc' are checked with a family.
    
    my $f = fetch_one("/taxa/single.json?name=$FAMILY&show=subcounts,disc",
		      "show=subcounts,disc");
    
    ok( $f->{gnc} && $f->{spc}, "show=subcounts adds the counts of genera and species" );
    ok( $f->{dsc}, "show=disc adds the discussion" );
};


# Check the block 'nav', which is available only for taxa/single. Its parents and
# classification must agree with taxa/list and the block 'classext'.

subtest 'nav block' => sub {
    
    my $r = fetch_one("/taxa/single.json?name=$FAMILY&show=nav,parent", "show=nav");
    
    return unless $r->{oid};
    
    # The kingdom is output by both 'nav' and 'class', but must appear only once.
    # [Added by Claude under the guidance of Michael McClennen.]
    
    my $both = $T->fetch_url("/taxa/single.json?name=$FAMILY&show=nav,classext",
			     "show=nav,classext: response OK");
    
    my $content = $both ? $both->content : '';
    my $n_kgl = () = $content =~ /"kgl":/g;
    my $n_kgn = () = $content =~ /"kgn":/g;
    
    ok( $n_kgl == 1 && $n_kgn == 1, "with 'class', the kingdom appears once" ) ||
	diag("    found 'kgl' $n_kgl times and 'kgn' $n_kgn times");
    
    my $c = fetch_one("/taxa/single.json?name=$FAMILY&show=classext", "show=classext");
    my $ip = fetch_one("/taxa/list.json?name=$FAMILY&rel=immpar", "rel=immpar");
    my $sp = fetch_one("/taxa/list.json?name=$FAMILY&rel=senpar", "rel=senpar");
    
    is( $r->{ipl}, $ip->{nam}, "the immediate parent is that of taxa/list" );
    is( $r->{prl}, $sp->{nam}, "the senior parent is that of taxa/list" );
    is( $r->{prr}, $sp->{rnk}, "and so is its rank" );
    
    if ( ok( ref $r->{prt} eq 'HASH', "nav has the parent record 'prt'" ) )
    {
	is( $r->{prt}{oid}, $sp->{oid}, "prt is the senior parent" );
	cmp_ok( $r->{prt}{siz}, '>', 0, "prt has a size" );
    }
    
    if ( ok( ref $r->{kgt} eq 'HASH', "nav has the kingdom record 'kgt'" ) )
    {
	is( $r->{kgt}{nam}, $r->{kgl}, "kgt is the kingdom named by kgl" );
	is( $r->{kgt}{oid}, $r->{kgn}, "kgt is the kingdom identified by kgn" );
	cmp_ok( $r->{kgt}{rnk}, '>', 21, "kgt has the rank of a kingdom" );
    }
    
    foreach my $prefix ( qw(ph cl od fm) )
    {
	next unless ok( ref $r->{"${prefix}t"} eq 'HASH', "nav has the record '${prefix}t'" );
	
	is( $r->{"${prefix}t"}{nam}, $c->{"${prefix}l"}, "${prefix}t is named as in classext" );
	is( $r->{"${prefix}t"}{oid}, $c->{"${prefix}n"}, "${prefix}t is identified as in classext" );
    }
    
    # The lists of children and genera have records with identifiers, names, ranks, and
    # sizes.
    
    foreach my $key ( qw(chl gns) )
    {
	next unless ok( ref $r->{$key} eq 'ARRAY' && @{$r->{$key}}, "nav has the list '$key'" );
	
	my @bad = grep { ! ($_->{oid} && $_->{oid} =~ /^txn:\d+$/ && $_->{nam} &&
			    $_->{rnk} > 0 && $_->{siz} > 0 && $_->{exs} >= 0) } @{$r->{$key}};
	
	ok( ! @bad, "the records in '$key' are complete" ) ||
	    diag("    for example '" . ($bad[0]{oid} // '') . "'");
    }
};


# Check the lists of subtaxa in the block 'nav': each list must contain only accepted
# names of the proper rank. [Added by Claude under the guidance of Michael McClennen:
# junior synonyms were listed as subtaxa, and the list of phyla was always empty.]

subtest 'nav lists' => sub {
    
    # For each taxon, the lists to check, with the relationship and rank that select
    # the names that may appear in each.
    
    my @CHECKS = ( [ 'Metazoa', 'phs', 'all_children', 'phylum' ],
		   [ 'Metazoa', 'chl', 'children', '' ],
		   [ 'Canis', 'chl', 'children', '' ],
		   [ 'Canis', 'sps', 'all_children', 'species' ] );
    
    foreach my $check ( @CHECKS )
    {
	my ($name, $key, $rel, $rank) = @$check;
	
	my $r = fetch_one("/taxa/single.json?name=$name&show=nav", "$name show=nav");
	
	next unless ok( ref $r->{$key} eq 'ARRAY' && @{$r->{$key}},
			"$name: nav has a nonempty list '$key'" );
	
	my $rank_param = $rank ? "&rank=$rank" : '';
	
	my @accepted = $T->fetch_records("/taxa/list.json?name=$name&rel=$rel$rank_param" .
					 "&taxon_status=accepted", "$name rel=$rel");
	
	my %accepted = map { $_->{nam} => 1 } @accepted;
	
	my @bad = grep { ! $accepted{$_->{nam}} } @{$r->{$key}};
	
	ok( ! @bad, "$name: the names in '$key' are accepted names of the proper rank" ) ||
	    diag("    for example '$bad[0]{nam}'");
    }
};


# Check the order of the children in the block 'nav': they must be the 10 accepted
# children with the most occurrences, ordered by name when the number is the same, which
# are the first 10 of taxa/list in that order. [Added by Claude under the guidance of
# Michael McClennen: the children were the 10 largest.]

subtest 'nav children' => sub {
    
    foreach my $name ( 'Canis', 'Metazoa' )
    {
	my $r = fetch_one("/taxa/single.json?name=$name&show=nav", "$name show=nav");
	
	next unless ok( ref $r->{chl} eq 'ARRAY' && @{$r->{chl}},
			"$name: nav has a nonempty list 'chl'" );
	
	my @all = $T->fetch_records("/taxa/list.json?name=$name&rel=children" .
				    "&taxon_status=accepted&order=n_occs.desc,name.asc",
				    "$name rel=children order=n_occs.desc");
	
	cmp_ok( scalar(@all), '>', 10, "$name has more than 10 children" );
	
	my @expected = map { $_->{nam} } grep { defined } @all[0..9];
	my @found = map { $_->{nam} } @{$r->{chl}};
	
	is_deeply( \@found, \@expected, "$name: 'chl' has the 10 children with the most occurrences" );
	
	my @counts = map { $_->{noc} // 0 } grep { defined } @all[0..9];
	my @unordered = grep { $counts[$_] > $counts[$_-1] } 1..$#counts;
	
	ok( ! @unordered, "$name: and these are in order of occurrences" );
    }
};


# Check the order of the other lists of subtaxa in the block 'nav': each must hold the 10
# accepted taxa of its rank with the most occurrences, ordered by name when the number is
# the same, which are the first 10 of taxa/list in that order. Metazoa has more than 100
# orders, families and genera. [Added by Claude under the guidance of Michael McClennen:
# the lists held the 10 largest, and those three were unsorted when longer than 100.]

subtest 'nav subtaxa' => sub {
    
    my @cases = ( [ 'Metazoa', 'phs', 'phylum' ], [ 'Metazoa', 'cls', 'class' ],
		  [ 'Metazoa', 'ods', 'order' ], [ 'Metazoa', 'fms', 'family' ],
		  [ 'Metazoa', 'gns', 'genus' ], [ 'Canis', 'sps', 'species' ] );
    
    my %nav;
    
    foreach my $case ( @cases )
    {
	my ($name, $key, $rank) = @$case;
	
	$nav{$name} //= fetch_one("/taxa/single.json?name=$name&show=nav", "$name show=nav");
	
	my $r = $nav{$name} || next;
	
	next unless ok( ref $r->{$key} eq 'ARRAY' && @{$r->{$key}},
			"$name: nav has a nonempty list '$key'" );
	
	my @expected = $T->fetch_records("/taxa/list.json?base_name=$name&rank=$rank" .
					 "&taxon_status=accepted&order=n_occs.desc,name.asc&limit=10",
					 "$name rank=$rank order=n_occs.desc");
	
	my @found = map { $_->{nam} } @{$r->{$key}};
	
	is_deeply( \@found, [ map { $_->{nam} } @expected ],
		   "$name: '$key' has the 10 taxa of rank $rank with the most occurrences" );
    }
};


# Check the block 'browse', which has the fields of 'nav' other than the lists of subtaxa.
# [Added by Claude under the guidance of Michael McClennen.]

subtest 'browse block' => sub {
    
    my %lists = map { $_ => 1 } qw(phs cls ods fms gns sgs sps sss);
    
    foreach my $name ( 'Metazoa', $FAMILY, 'Canis' )
    {
	my $nav = fetch_one("/taxa/single.json?name=$name&show=nav", "$name show=nav") || next;
	my $browse = fetch_one("/taxa/single.json?name=$name&show=browse", "$name show=browse")
	    || next;
	
	my %expected = map { $_ => $nav->{$_} } grep { ! $lists{$_} } keys %$nav;
	
	ok( (grep { $lists{$_} } keys %$nav), "$name: nav has at least one list of subtaxa" );
	ok( ref $browse->{chl} eq 'ARRAY' && @{$browse->{chl}}, "$name: browse has the children" );
	is_deeply( $browse, \%expected, "$name: browse has the fields of nav except the lists" );
    }
    
    my $r = fetch_one("/taxa/single.json?name=$FAMILY&show=classext,browse", "show=classext,browse");
    
    is( $r && $r->{kgl}, 'Animalia', "show=classext,browse gives the kingdom" );
};


# Return the number of records that the given URL would return, from its 'rowcount'.
# [Added by Claude under the guidance of Michael McClennen.]

sub count_of {
    
    my ($url, $label) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    $T->fetch_url("$url&rowcount&limit=0", $label) || return;
    
    return $T->get_meta('last', 'records_found') // 0;
}


# Check the numbers that the taxonomy app shows, given by the block 'counts' and by
# 'n_children' and 'n_siblings' in the block 'browse'. Each must agree with the
# operation that lists the records it counts. The numbers are computed by the nightly
# table build, so they may differ if records have been entered since the build. The taxa
# include a junior synonym, a taxon classified by an opinion about its junior synonym
# (Bryozoa), a taxon whose parent is a junior synonym (Agastapleura), an invalid name (a
# nomen dubium), a genus with invalid names (Stauroplegma), an invalid genus with an
# invalid species (Agrosaurus), and a taxon with no parent (Life).
# [Added by Claude under the guidance of Michael McClennen.]

subtest 'counts block' => sub {
    
    my %build_time;
    
    foreach my $name ( 'Canis', 'Canis familiaris', 'Bryozoa', 'Ectoprocta', 'Agastapleura',
		       'Stauroplegma brevispina', 'Stauroplegma', 'Agrosaurus', 'Life',
		       $FAMILY )
    {
	my $r = fetch_one("/taxa/single.json?name=$name&show=browse,counts", "$name counts");
	
	next unless $r->{oid};
	
	my $id = $r->{oid};
	
	like( $r->{bld}, qr{ ^ \d\d\d\d-\d\d-\d\d \s \d\d:\d\d:\d\d $ }xs,
	      "$name: build_time is a date and time" );
	
	$build_time{$r->{bld} // ''} = 1;
	
	is( $r->{chc} // 0,
	    count_of("/taxa/list.json?id=$id&rel=children&taxon_status=accepted",
		     "$name children"),
	    "$name: n_children is the number of accepted children" );
	
	# The siblings do not include the taxon itself, which is one of the accepted
	# children of its parent if it is accepted, that is if it has no accepted name.
	
	if ( $r->{par} )
	{
	    my $self = $r->{acc} ? 0 : 1;
	    
	    is( $r->{sbc} // 0,
		count_of("/taxa/list.json?id=$r->{par}&rel=children&taxon_status=accepted",
			 "$name siblings") - $self,
		"$name: n_siblings is the number of other accepted children of the parent" );
	}
	
	else
	{
	    is( $r->{sbc}, 0, "$name: n_siblings is zero with no parent" );
	}
	
	my @opinions = $T->fetch_records("/taxa/opinions.json?id=$id&op_type=all",
					 "$name opinions", { no_records_ok => 1 });
	
	is( $r->{opc} // 0, scalar(@opinions), "$name: n_opinions is the number of opinions" );
	
	is( $r->{rfc} // 0, count_of("/taxa/refs.json?id=$id&select=all", "$name refs"),
	    "$name: n_refs is the number of references" );
	
	my ($class) = grep { $_->{otp} && $_->{otp} eq 'C' } @opinions;
	
	if ( $class )
	{
	    is( $r->{cop}, $class->{oid}, "$name: class_opinion_no is the classifying opinion" );
	    is( $r->{coa}, $class->{oat}, "$name: class_opinion_author is its author" );
	    is( $r->{coy}, $class->{opy}, "$name: class_opinion_pubyr is its year" );
	}
	
	# The opinion that sets the spelling of the name is given only if it is not the
	# classifying opinion. Bryozoa is known to have one.
	
	if ( $r->{spn} )
	{
	    my ($spelling) = grep { $_->{oid} eq $r->{spn} } @opinions;
	    
	    isnt( $r->{spn}, $r->{cop}, "$name: spelling_opinion_no is not the classifying opinion" );
	    ok( $spelling && $spelling->{nam} eq $r->{nam},
		"$name: spelling_opinion_no is an opinion about this name" );
	}
	
	elsif ( $name eq 'Bryozoa' )
	{
	    fail( "$name: has spelling_opinion_no" );
	}
	
	# The synonyms and variants are listed with the taxon itself, which they do not
	# count.
	
	is( $r->{vrc} // 0,
	    count_of("/taxa/list.json?id=$id&rel=variants", "$name variants") - 1,
	    "$name: n_variants is the number of other spellings" );
	
	is( $r->{syc} // 0,
	    count_of("/taxa/list.json?id=$id&rel=synonyms", "$name synonyms") - 1,
	    "$name: n_synonyms is the number of synonyms" );
	
	is( $r->{ivc} // 0,
	    count_of("/taxa/list.json?id=$id&rel=children&taxon_status=invalid",
		     "$name invalid names"),
	    "$name: n_invalid is the number of invalid names" );
    }
    
    is( scalar(keys %build_time), 1, "build_time is the same for every taxon" );
};


# Check the thumbnail images of taxa (taxa/thumb), using the image identifier given by the
# block 'img'. The images are 64x64 PNG images, and the JSON format describes them. The
# icons (taxa/icon) are no longer available, so they are not tested.

subtest 'thumbnails' => sub {
    
    my $r = fetch_one("/taxa/single.json?name=$GENUS&show=img", "show=img");
    
    ok( $r->{img} && $r->{img} =~ /^php:(\d+)$/, "show=img gives an image identifier" ) ||
	return;
    
    my $image_no = $1;
    
    my $png = $T->fetch_url("/taxa/thumb.png?id=$r->{img}", "thumb.png") || return;
    my $png2 = $T->fetch_url("/taxa/thumb.png?id=$image_no", "thumb.png numeric id");
    
    my $content = $png->content;
    my ($width, $height) = unpack("NN", substr($content, 16, 8));
    
    like( $png->header('Content-Type'), qr{^image/png}, "the content type is image/png" );
    is( substr($content, 0, 8), "\x89PNG\r\n\x1a\n", "the content is a PNG image" );
    ok( $width == 64 && $height == 64, "the image is 64x64" ) ||
	diag("    got ${width}x$height");
    ok( $png2 && $png2->content eq $content, "a numeric identifier gives the same image" );
    
    my $info = fetch_one("/taxa/thumb.json?id=$r->{img}", "thumb.json");
    
    is( $info->{oid}, $r->{img}, "thumb.json describes the image" );
    ok( $info->{uid} && $info->{lic}, "and gives its identifier and license" );
    
    $T->fetch_nocheck("/taxa/thumb.png?id=999999999", "unknown image");
    
    $T->ok_response_code('404', "an unknown image gets a 404 response");
    
    $T->fetch_nocheck("/taxa/thumb.png?id=abc", "bad image identifier");
    
    $T->ok_response_code('400', "a bad image identifier gets a 400 response");
    
    # The image of a taxon can also be fetched by the parameters 'taxon_id' and 'name'.
    # Every form of the identifier gives the image that the block 'img' gives, and so do
    # the name, a junior synonym and its senior synonym, and a name with an exclusion.
    # Homonyms selected by a prefix have different images.
    # [Added by Claude under the guidance of Michael McClennen, from pb2-16-taxa-images.t]
    
    my ($taxon_no) = $r->{oid} =~ /(\d+)/;
    
    foreach my $param ( "taxon_id=$r->{oid}", "taxon_id=$taxon_no", "taxon_id=var:$taxon_no",
			"name=$GENUS" )
    {
	my $i = fetch_one("/taxa/thumb.json?$param", "thumb.json?$param");
	
	is( $i->{oid}, $r->{img}, "thumb.json?$param gives the image of the taxon" );
    }
    
    my $png3 = $T->fetch_url("/taxa/thumb.png?name=$GENUS", "thumb.png by name");
    
    ok( $png3 && $png3->content eq $content, "thumb.png by name gives the same image" );
    
    my %image;
    
    foreach my $name ( $SENIOR, $JUNIOR, $EXCLUSION, $EXCLUSION_BASE, $HOMONYM_1, $HOMONYM_2 )
    {
	$image{$name} = fetch_one("/taxa/thumb.json?name=$name", "thumb.json name=$name")->{oid};
    }
    
    ok( $image{$SENIOR} && $image{$JUNIOR} eq $image{$SENIOR},
	"a junior synonym gives the image of its senior synonym" );
    ok( $image{$EXCLUSION_BASE} && $image{$EXCLUSION} eq $image{$EXCLUSION_BASE},
	"a name with an exclusion gives the image of the taxon" );
    ok( $image{$HOMONYM_1} && $image{$HOMONYM_2} && $image{$HOMONYM_1} ne $image{$HOMONYM_2},
	"homonyms selected by a prefix give different images" );
    
    foreach my $c ( [ "name=$GENUS,$SENIOR", '400', "two names" ],
		    [ "name=not a taxon", '404', "a name not found" ],
		    [ "name=not*a*taxon", '400', "a name with a bad character" ] )
    {
	my ($params, $code, $label) = @$c;
	
	$T->fetch_nocheck("/taxa/thumb.png?$params", $label);
	
	$T->ok_response_code($code, "$label gets a $code response");
    }
};


# Check a junior synonym. Its accepted name is that of taxa/list with rel=accepted, and
# with 'acconly' it is not returned, because it is not accepted.

subtest 'accepted names' => sub {
    
    my $r = fetch_one("/taxa/single.json?name=$JUNIOR", "junior synonym");
    
    return unless $r->{oid};
    
    my $a = fetch_one("/taxa/list.json?name=$JUNIOR&rel=accepted", "rel=accepted");
    
    like( $r->{tdf}, qr{synonym}, "the difference says it is a synonym" );
    is( $r->{acn}, $SENIOR, "the accepted name is the senior synonym" );
    is( $r->{acc}, $a->{oid}, "and it is the one that taxa/list reports" );
    
    $T->fetch_nocheck("/taxa/single.json?name=$JUNIOR&show=acconly", "acconly");
    
    $T->ok_response_code('404', "with 'acconly', a junior synonym gets a 404 response");
    $T->ok_error_like(qr{not an accepted version.*$SENIOR}, "and the error says it is not " .
		      "accepted, and gives the accepted name");
    
    my $s = fetch_one("/taxa/single.json?name=$SENIOR&show=acconly", "acconly accepted");
    
    is( $s->{nam}, $SENIOR, "with 'acconly', an accepted name is returned" );
};


# Check the special parameters: strict, textresult, save, markrefs, lb, header, and
# noheader.

subtest 'special params' => sub {
    
    # With 'strict', a name that does not match gives an error and a warning.
    
    my $strict = $T->fetch_nocheck("/taxa/single.json?name=badtaxon&strict", "strict");
    my $loose = $T->fetch_nocheck("/taxa/single.json?name=badtaxon&strict=no", "strict=no");
    
    $T->cmp_ok_errors($strict, '==', 1, "strict gives one error");
    $T->cmp_ok_warnings($strict, '==', 1, "strict gives one warning");
    $T->ok_warning_like($strict, qr{badtaxon}, "strict gives the proper warning");
    $T->cmp_ok_errors($loose, '==', 1, "strict=no gives one error");
    $T->ok_warning_like($loose, qr{badtaxon}, "strict=no gives the proper warning");
    
    # 'textresult' changes the content type but not the content.
    
    my $text = $T->fetch_url("/taxa/single.csv?name=$FAMILY&textresult", "textresult");
    my $csv = $T->fetch_url("/taxa/single.csv?name=$FAMILY", "csv");
    
    $T->ok_content_type($text, 'text/plain', 'utf-?8', "textresult gives text/plain");
    $T->ok_content_type($csv, 'text/csv', 'utf-?8', "csv gives text/csv");
    is( $text->content, $csv->content, "textresult gives the same content" );
    
    # 'save' sets the file name in the disposition header. The format txt has none.
    
    my $h = 'Content-Disposition';
    
    my $tsv = $T->fetch_url("/taxa/single.tsv?name=$FAMILY", "tsv");
    my $txt = $T->fetch_url("/taxa/single.txt?name=$FAMILY", "txt");
    my $s1 = $T->fetch_url("/taxa/single.csv?name=$FAMILY&save", "save");
    my $s2 = $T->fetch_url("/taxa/single.csv?name=$FAMILY&save=foo", "save=foo");
    my $s3 = $T->fetch_url("/taxa/single.csv?name=$FAMILY&save=foo.bar", "save=foo.bar");
    
    is( $csv->header($h), 'attachment; filename="pbdb_data.csv"', "csv is an attachment" );
    is( $tsv->header($h), 'attachment; filename="pbdb_data.tsv"', "tsv is an attachment" );
    ok( ! defined $txt->header($h), "txt is not an attachment" );
    is( $s1->header($h), 'attachment; filename="pbdb_data.csv"', "save gives the default name" );
    is( $s2->header($h), 'attachment; filename="foo.csv"', "save=foo gives foo.csv" );
    is( $s3->header($h), 'attachment; filename="foo.bar"', "save=foo.bar gives foo.bar" );
    
    # 'markrefs' adds <i> and <b> to the formatted reference, and nothing else. The
    # reference has accented characters, which must be reported properly.
    
    my $marked = fetch_one("/taxa/single.txt?name=$ACCENTED_REF&show=ref&markrefs",
			   "markrefs")->{primary_reference} // '';
    my $unmarked = fetch_one("/taxa/single.txt?name=$ACCENTED_REF&show=ref&markrefs=no",
			     "markrefs=no")->{primary_reference} // '';
    my $default = fetch_one("/taxa/single.txt?name=$ACCENTED_REF&show=ref",
			    "no markrefs")->{primary_reference} // '';
    my $json_marked = fetch_one("/taxa/single.json?name=$ACCENTED_REF&show=ref&markrefs",
				"markrefs json")->{ref} // '';
    
    (my $stripped = $marked) =~ s{ < /? [ib] > }{}xg;
    
    like( $marked, qr{<i>}, "markrefs adds <i>" );
    like( $marked, qr{<b>}, "markrefs adds <b>" );
    is( $stripped, $unmarked, "and nothing else" );
    is( $unmarked, $default, "the default is markrefs=no" );
    is( $json_marked, $marked, "json gives the same marked reference" );
    
    {
	use utf8;
	
	like( $marked, qr{ó}, "the reference has the character 'ó'" );
	like( $marked, qr{ñ}, "the reference has the character 'ñ'" );
    }
    
    # 'lb=cr' ends lines with a carriage return. The default is crlf.
    
    my $cr = $T->fetch_url("/taxa/single.txt?name=$FAMILY&lb=cr", "lb=cr");
    
    like( $csv->content, qr{\r\n}, "the default line ending is crlf" );
    like( $cr->content, qr{"\r"}, "lb=cr ends lines with cr" );
    unlike( $cr->content, qr{\n}, "and not with lf" );
    
    # 'noheader' and 'header=no' leave out the header line.
    
    my $nohead = $T->fetch_url("/taxa/single.csv?name=$FAMILY&noheader", "noheader");
    my $headno = $T->fetch_url("/taxa/single.csv?name=$FAMILY&header=no", "header=no");
    my $headyes = $T->fetch_url("/taxa/single.csv?name=$FAMILY&header=yes", "header=yes");
    
    like( $csv->content, qr{"orig_no"}, "the default has a header" );
    unlike( $nohead->content, qr{"orig_no"}, "noheader has no header" );
    unlike( $headno->content, qr{"orig_no"}, "header=no has no header" );
    like( $headyes->content, qr{"orig_no"}, "header=yes has a header" );
};


# Check that bad parameters get the proper responses.

subtest 'bad parameters' => sub {
    
    my @cases = ( [ "id=$VT_NO&foo=bar", '400', qr{parameter 'foo'}i, "unknown parameter" ],
		  [ "id=abc_def", '400', qr{valid identifier}i, "bad identifier" ],
		  [ "id=txn:234,txn:345", '400', qr{single}i, "more than one identifier" ],
		  [ "name=Canis, felis", '400', qr{single taxon name}i, "more than one name" ],
		  [ "name=Canis, >felis", '400', qr{single taxon name|invalid character}i,
		    "more than one name, one invalid" ],
		  [ "", '400', qr{name|id}i, "no name or identifier" ],
		  [ "name=$FAMILY&id=$VT_NO", '400', undef, "both name and identifier" ] );
    
    foreach my $c ( @cases )
    {
	my ($params, $code, $error, $label) = @$c;
	
	$T->fetch_nocheck("/taxa/single.json?$params", $label);
	
	$T->ok_response_code($code, "$label gets a $code response");
	$T->ok_error_like($error, "$label gets the proper error") if $error;
    }
    
    # A name with an invalid character, or a misplaced parenthesis, gets a 400 or 404
    # response. A name that is well formed but not in the database gets a 404 response.
    
    my $m = $T->fetch_nocheck("/taxa/single.json?name=Felis \@catus", "invalid character");
    
    $T->ok_response_code($m, '400,404', "an invalid character gets a 400 or 404 response");
    ok( $T->has_error_like($m, qr{invalid character}i) ||
	$T->has_warning_like($m, qr{invalid character}i),
	"an invalid character gets an error or warning" );
    
    foreach my $c ( [ '(not) a taxon', '400,404' ], [ 'not (a) taxon', '404' ],
		    [ 'not a (taxon)', '400,404' ], [ 'not a taxon', '404' ] )
    {
	my ($name, $code) = @$c;
	
	$T->fetch_nocheck("/taxa/single.json?name=$name", "name '$name'");
	
	$T->ok_response_code($code, "name '$name' gets a $code response");
    }
};


# Check the identifiers that stand for an unknown family.

subtest 'unknown taxon' => sub {
    
    foreach my $id ( 'txn:NF1', 'txn:NF', 'NF1', 'NF' )
    {
	my $r = fetch_one("/taxa/single.json?id=$id", "id=$id");
	
	ok( $r->{oid} && $r->{oid} =~ /^txn:NF1?$/ && $r->{rnk} eq '9' &&
	    $r->{nam} =~ /^NO_FAMILY_SPECIFIED$|^UNKNOWN FAMILY$/,
	    "id=$id gives an unknown family" ) ||
		diag("    got '" . ($r->{oid} // '') . "', '" . ($r->{nam} // '') . "'");
    }
};
