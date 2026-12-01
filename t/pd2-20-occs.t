# -*- mode: cperl -*-
#
# PBDB 1.2
# --------
#
# The purpose of this file is to test the operations /data1.2/occs/single, occs/list,
# occs/byref, and occs/display, which return fossil occurrences: their selection by
# identifier, collection, and taxonomy, the identification and taxonomic filters, the age
# and date filters, the people who entered them, the output formats and blocks, the
# ordering, and the special parameters that page and count the results.
#
# Added by Claude under the guidance of Michael McClennen, to replace pb2-20-occs.t.
#
# These tests run against the live data, so they check that the results are consistent
# with each other and with taxa/list and colls/list rather than checking exact counts.
# Each subtest fetches everything it needs, and does not depend on the others.

use strict;

use feature 'unicode_strings';
use feature 'fc';

use Test::More tests => 20;

use lib qw(lib ../lib t);

use Tester;
use Unicode::Normalize qw(NFD);


# Use the following taxa and other values in the tests. If these ever become unsuitable,
# they can be replaced with other values here.

my $FAMILY = 'Canidae';			# a family with reidentified occurrences
my $SUBFAMILY = 'Caninae';		# a subfamily of it
my $GENUS = 'Canis';			# a genus in it, with junior synonyms
my $MATCH_NAME = 'Canis lupus%';	# a pattern that matches a species and its subspecies
my $STATUS_TAXON = 'Stegosauridae';	# a family with junior synonyms and invalid names
my $PRES_TAXON = 'Ornithopoda';		# a taxon with form taxa and ichnotaxa
my $PLANT_TAXON = 'Ginkgo';		# a plant taxon, for the block 'plant'
my $INTERVAL = 'Miocene';		# an interval in which many of $FAMILY occur
my $FORMATION = 'Ash Hollow';		# a formation in which many of $FAMILY occur
my $REID_COLL = 'col:18126';		# a collection with reidentified occurrences
my $REID_OCC = 'occ:184924';		# a reidentified occurrence in it
my $REID = 'rei:30185';			# and its latest reidentification
my $DISPLAY_COLL = 'col:1234';		# the collection in the example for occs/display

# The kinds of invalid names and junior synonyms, which begin the field 'difference'.

my $INVALID = qr{^(nomen dubium|nomen nudum|nomen vanum|nomen oblitum|invalid subgroup of)};
my $JUNIOR = qr{^(subjective synonym of|objective synonym of|replaced by|misspelling of)};

# For each output block, a field that it adds to at least one of the occurrences of
# $FAMILY in JSON output. The block 'plant' adds its field only to plants, and 'etbasis'
# annotates the block 'ecospace'.

my %BLOCK_FIELD = ( attr => 'att', class => 'fml', classext => 'fmn', phylo => 'fml',
		    genus => 'gnl', subgenus => 'gnl', ident => 'idg', rem => 'ocm',
		    img => 'img', abund => 'abu', typeloc => 'tlc', ecospace => 'jev',
		    ttaph => 'jco', taphonomy => 'jco', coll => 'cnm', coords => 'lat',
		    loc => 'cc2', bin => 'lv1', paleoloc => 'pla', prot => 'ptd', time => 'cxi',
		    timebins => 'tbl', timecompare => 'tbb', ages => 'agb', strat => 'sfm',
		    stratext => 'szn', lith => 'lt1', lithext => 'la1', methods => 'ccu',
		    env => 'env', geo => 'tec', ctaph => 'tpc', comps => 'cpa', resgroup => 'rgp',
		    ref => 'ref', refattr => 'aut', ent => 'ati', entname => 'ath',
		    crmod => 'dcr', full => 'att' );

# For each value of the parameter 'order', a function that returns the value by which
# the occurrences are ordered, whether it is compared as a number, and the default
# direction. The values for 'identification' are compared component by component. The
# 'reso' of an occurrence is the rank of its taxon.

my %ORDER = ( id => [ sub { $_[0]{oid} =~ /(\d+)/ ? $1 : undef }, 1, 'asc' ],
	      coll_id => [ sub { $_[0]{cid} =~ /(\d+)/ ? $1 : undef }, 1, 'asc' ],
	      ref => [ sub { ($_[0]{rid} // '') =~ /(\d+)/ ? $1 : undef }, 1, 'asc' ],
	      identification => [ sub { join("\t", map { fold($_[0]{$_}) } qw(idg idf ids idss)) },
				  0, 'asc' ],
	      max_ma => [ sub { $_[0]{eag} }, 1, 'desc' ],
	      min_ma => [ sub { $_[0]{lag} }, 1, 'desc' ],
	      agespan => [ sub { $_[0]{eag} - $_[0]{lag} }, 1, 'asc' ],
	      reso => [ sub { $_[0]{rnk} }, 1, 'asc' ],
	      created => [ sub { $_[0]{dcr} }, 0, 'desc' ],
	      modified => [ sub { $_[0]{dmd} }, 0, 'desc' ] );

# The values of 'order' that sort by text whose order the database collation decides,
# and the field that holds the value. For these, the test checks that equal values are
# together and that '.desc' reverses '.asc'. The order 'country' sorts by the name of
# the country, which is not in the output, so the field is its code.

my %GROUP_ORDER = ( name => 'cnm', formation => 'sfm', geogroup => 'sgr', member => 'smb',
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


# Return the identifiers of a list of records. A reidentification is identified by its
# occurrence and reidentification identifiers together.

sub record_ids {
    
    return map { $_->{eid} ? "$_->{oid}/$_->{eid}" : $_->{oid} } @_;
}


# Return the occurrence identifiers of a list of records, each one once.

sub occ_ids {
    
    my %seen;
    
    return grep { ! $seen{$_}++ } map { $_->{oid} } @_;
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
			 " do not, for example '" . (record_ids($bad[0]))[0] . "'"
			 : "no records"));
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
# values as JSON with the same vocabulary.

subtest 'formats' => sub {
    
    my $url = "occs/list.%s?base_name=$GENUS&show=attr,coll";
    
    my @txt = $T->fetch_records("/" . sprintf($url, 'txt'), "txt");
    
    return unless @txt;
    
    my @csv = $T->fetch_records("/" . sprintf($url, 'csv'), "csv");
    my @tsv = $T->fetch_records("/" . sprintf($url, 'tsv'), "tsv");
    my @json = $T->fetch_records("/" . sprintf($url, 'json') . "&vocab=pbdb", "json vocab=pbdb");
    
    is_deeply( \@csv, \@txt, "csv gives the same records as txt" );
    is_deeply( \@tsv, \@txt, "tsv gives the same records as txt" );
    
    # JSON leaves out empty fields, which the text formats include. The text formats
    # write line breaks as '\r' and '\n', so that each record is on one line.
    
    my @txt_values = map { my $r = $_; +{ map { $_ => $r->{$_} } grep { $r->{$_} ne '' }
					    keys %$r } } @txt;
    
    foreach my $r ( @json )
    {
	s/\r/\\r/g, s/\n/\\n/g foreach values %$r;
    }
    
    is_deeply( \@json, \@txt_values, "json vocab=pbdb gives the same values as txt" );
};


# Check occs/single and the selection of occurrences by identifier. An occurrence
# identifier gives the latest identification, a reidentification identifier gives that
# identification, and idtype=orig gives the original one.

subtest 'single and list by identifier' => sub {
    
    my @list = $T->fetch_records("/occs/list.json?coll_id=$REID_COLL&show=ident",
				 "list by coll_id");
    
    return unless @list;
    
    my @some = @list[0..4];
    my $ids = join(',', map { $_->{oid} } @some);
    my $numeric = join(',', map { $_->{oid} =~ /(\d+)/ } @some);
    
    my @r = $T->fetch_records("/occs/list.json?occ_id=$ids&show=ident", "occ_id");
    
    is_deeply( \@r, \@some, "occ_id gives those occurrences, with the same values" );
    
    my @n = $T->fetch_records("/occs/list.json?id=$numeric&show=ident", "numeric id");
    
    is_deeply( [ record_ids(@n) ], [ record_ids(@some) ], "numeric identifiers give the same" );
    
    my ($single) = $T->fetch_records("/occs/single.json?id=$some[0]{oid}&show=ident",
				     "occs/single");
    
    is_deeply( $single, $some[0], "occs/single gives the same values as occs/list" );
    
    # A reidentified occurrence.
    
    my ($latest) = $T->fetch_records("/occs/single.json?id=$REID_OCC", "reidentified");
    my ($reid) = $T->fetch_records("/occs/single.json?id=$REID", "by reid");
    my ($orig) = $T->fetch_records("/occs/single.json?id=$REID_OCC&idtype=orig", "idtype=orig");
    
    is( $latest->{eid}, $REID, "an occurrence identifier gives the latest identification" );
    is( $reid->{oid}, $REID_OCC, "a reidentification identifier gives its occurrence" );
    ok( $orig && ! $orig->{eid} && ($orig->{flg} // '') =~ /R/,
	"idtype=orig gives the original identification, flagged 'R'" );
    isnt( $orig->{tna}, $latest->{tna}, "which has a different name" );
};


# Check the selection by collection. occs/list must give the same number of occurrences
# as colls/single reports, and occs/display must give every identification of them.

subtest 'coll_id and occs/display' => sub {
    
    my @occs = $T->fetch_records("/occs/list.json?coll_id=$REID_COLL", "coll_id");
    
    return unless @occs;
    
    my ($coll) = $T->fetch_records("/colls/single.json?id=$REID_COLL", "colls/single");
    
    is( scalar(@occs), $coll->{noc}, "coll_id gives the number of occurrences colls/single reports" );
    all_ok( \@occs, sub { $_[0]{cid} eq $REID_COLL }, "they are all in that collection" );
    
    my @all = $T->fetch_records("/occs/list.json?coll_id=$REID_COLL&idtype=all", "idtype=all");
    my @display = $T->fetch_records("/occs/display.json?coll_id=$REID_COLL", "occs/display");
    
    same_set_ok( [ record_ids(@display) ], [ record_ids(@all) ],
		 "occs/display gives the identifications that idtype=all gives" );
    
    # occs/display got a 500 response for every request, because its access filter named
    # a table that the query did not include.
    
    my @example = $T->fetch_records("/occs/display.json?coll_id=$DISPLAY_COLL",
				    "occs/display example");
    my @example_list = $T->fetch_records("/occs/list.json?coll_id=$DISPLAY_COLL",
					 "occs/list of the example");
    
    same_set_ok( [ occ_ids(@example) ], [ occ_ids(@example_list) ],
		 "the example for occs/display gives the occurrences of that collection" );
};


# Check the parameter 'idtype' and the flag 'all_idents'. With a base name, 'orig'
# gives the original identifications, 'reid' all of the identifications of occurrences
# that were reidentified, and 'all' all identifications; 'latest' is the default.

subtest 'idtype and all_idents' => sub {
    
    my %r;
    
    foreach my $type ( qw(latest orig reid all) )
    {
	$r{$type} = [ $T->fetch_records("/occs/list.json?base_name=$FAMILY&idtype=$type",
					"idtype=$type") ];
    }
    
    return unless @{$r{latest}};
    
    my @default = $T->fetch_records("/occs/list.json?base_name=$FAMILY", "default");
    
    is_deeply( [ record_ids(@default) ], [ record_ids(@{$r{latest}}) ],
	       "the default is idtype=latest" );
    all_ok( $r{latest}, sub { ($_[0]{flg} // '') !~ /R/ },
	    "idtype=latest gives only latest identifications" );
    all_ok( $r{orig}, sub { ! $_[0]{eid} }, "idtype=orig gives only original identifications" );
    
    # A reidentification that does not fall under the base name is left out, so some
    # occurrences have only their original identification, flagged 'R'.
    
    my %reidentified = map { $_->{oid} => 1 } grep { $_->{eid} || ($_->{flg} // '') =~ /R/ }
	@{$r{reid}};
    
    all_ok( $r{reid}, sub { $reidentified{$_[0]{oid}} },
	    "idtype=reid gives only occurrences that were reidentified" );
    same_set_ok( [ record_ids(@{$r{all}}) ],
		 [ record_ids(@{$r{orig}}, grep { $_->{eid} } @{$r{reid}}) ],
		 "idtype=all gives the original identifications and the reidentifications" );
    same_set_ok( [ record_ids(grep { ($_->{flg} // '') !~ /R/ } @{$r{all}}) ],
		 [ record_ids(@{$r{latest}}) ],
		 "and the ones not flagged 'R' are those of idtype=latest" );
    
    # With all_idents, every identification of the selected occurrences is returned,
    # including those that do not fall under the base name.
    
    my @idents = $T->fetch_records("/occs/list.json?base_name=$FAMILY&all_idents",
				   "all_idents");
    
    same_set_ok( [ occ_ids(@idents) ], [ occ_ids(@{$r{latest}}) ],
		 "all_idents gives the same occurrences as idtype=latest" );
    subset_ok( [ record_ids(grep { $_->{eid} } @{$r{all}}) ], [ record_ids(@idents) ],
	       "and every reidentification of them" );
};


# Check the selection by taxonomy. base_name gives the occurrences of a taxon and its
# subtaxa, taxon_name those of the taxon and its synonyms only, and 'immediate' leaves
# out the junior synonyms.

subtest 'base_name, taxon_name, and their identifiers' => sub {
    
    my @base = $T->fetch_records("/occs/list.json?base_name=$FAMILY&show=ident", "base_name");
    
    return unless @base;
    
    my @taxa = $T->fetch_records("/taxa/list.json?base_name=$FAMILY", "taxa/list");
    
    subset_ok( [ map { $_->{tid} } @base ], [ map { $_->{oid} } @taxa ],
	       "the accepted names are in the subtree of taxa/list" );
    
    my ($family) = grep { $_->{nam} eq $FAMILY } @taxa;
    my @by_id = $T->fetch_records("/occs/list.json?base_id=$family->{oid}", "base_id");
    
    same_set_ok( [ record_ids(@by_id) ], [ record_ids(@base) ], "base_id gives the same" );
    
    # An exclusion, with '^' or exclude_id.
    
    my @sub = $T->fetch_records("/occs/list.json?base_name=$SUBFAMILY", "subfamily");
    my @excl = $T->fetch_records("/occs/list.json?base_name=$FAMILY^$SUBFAMILY", "exclusion");
    
    divides_ok( [ record_ids(@sub) ], [ record_ids(@excl) ], [ record_ids(@base) ],
		"base_name with an exclusion and the excluded taxon make up all" );
    
    my ($subfamily) = grep { $_->{nam} eq $SUBFAMILY } @taxa;
    my @excl_id = $T->fetch_records("/occs/list.json?base_name=$FAMILY" .
				    "&exclude_id=$subfamily->{oid}", "exclude_id");
    
    same_set_ok( [ record_ids(@excl_id) ], [ record_ids(@excl) ], "exclude_id gives the same" );
    
    # taxon_name gives the occurrences identified to the genus itself or one of its
    # synonyms, not to species in it.
    
    my ($genus) = grep { $_->{nam} eq $GENUS } @taxa;
    my @genus_base = $T->fetch_records("/occs/list.json?base_name=$GENUS&show=ident",
				       "genus base_name");
    my @genus_name = $T->fetch_records("/occs/list.json?taxon_name=$GENUS", "taxon_name");
    my @genus_id = $T->fetch_records("/occs/list.json?taxon_id=$genus->{oid}", "taxon_id");
    
    same_set_ok( [ record_ids(@genus_name) ],
		 [ record_ids(grep { $_->{tid} eq $genus->{oid} && ! $_->{idf} &&
					 ($_->{ids} // '') =~ /^(sp\.|spp\.|indet\.)?$/ }
			      @genus_base) ],
		 "taxon_name gives the occurrences identified to the genus" );
    same_set_ok( [ record_ids(@genus_id) ], [ record_ids(@genus_name) ],
		 "taxon_id gives the same" );
    
    # The occurrences left out by 'immediate' are those of the junior synonyms of the
    # genus and their subtaxa.
    
    my @immediate = $T->fetch_records("/occs/list.json?base_name=$GENUS&immediate",
				      "immediate");
    my @juniors = grep { $_->{tdf} } $T->fetch_records("/taxa/list.json?name=$GENUS&rel=synonyms",
						       "synonyms");
    my $junior_ids = join(',', map { $_->{oid} } @juniors);
    my @of_juniors = fetch_any("/occs/list.json?base_id=$junior_ids&immediate",
			       "occurrences of the junior synonyms");
    
    ok( @juniors, "the genus has junior synonyms" );
    divides_ok( [ record_ids(@immediate) ], [ record_ids(@of_juniors) ],
		[ record_ids(@genus_base) ],
		"immediate leaves out the occurrences of the junior synonyms" );
};


# Check the parameter 'match_name'. It must give the occurrences identified to the
# matching names, including their subspecies.

subtest 'match_name' => sub {
    
    my @match = $T->fetch_records("/occs/list.json?match_name=$MATCH_NAME&show=ident",
				  "match_name");
    
    return unless @match;
    
    my ($genus, $species) = split / /, $MATCH_NAME;
    $species =~ s/%$//;
    
    all_ok( \@match, sub { $_[0]{idg} eq $genus && $_[0]{ids} =~ /^\Q$species/ },
	    "every occurrence is identified with a matching name" );
    
    # Every occurrence of the species identified with the genus and species names, or
    # with a subspecies, is selected. A pattern ending in a wildcard left out every
    # subspecies.
    
    my @base = $T->fetch_records("/occs/list.json?base_name=$genus $species&show=ident",
				 "base_name of the species");
    my @named = grep { ($_->{idg} // '') eq $genus && ! $_->{idf} &&
			   ($_->{ids} // '') eq $species } @base;
    
    subset_ok( [ record_ids(@named) ], [ record_ids(@match) ],
	       "match_name gives the occurrences of the species identified with that name" );
    ok( grep( { $_->{idss} } @match ), "including those identified to a subspecies" );
    
    # The block 'ident' gives the subspecies name, which it left out.
    
    all_ok( [ grep { $_->{idss} } @match ],
	    sub { ($_[0]{idn} || $_[0]{tna}) =~ /\Q$_[0]{idss}\E$/ },
	    "the block 'ident' gives the subspecies of the identified name" );
};


# Check the parameters 'taxon_status'. 'valid' and 'invalid' divide the occurrences, and
# 'senior' and 'junior' divide the valid ones. The field 'difference' must agree.

subtest 'taxon_status' => sub {
    
    my %r;
    
    foreach my $status ( qw(all valid invalid senior junior) )
    {
	$r{$status} = [ fetch_any("/occs/list.json?base_name=$STATUS_TAXON&taxon_status=$status",
				  "taxon_status=$status") ];
    }
    
    return unless @{$r{all}};
    
    divides_ok( [ record_ids(@{$r{valid}}) ], [ record_ids(@{$r{invalid}}) ],
		[ record_ids(@{$r{all}}) ], "valid and invalid make up all" );
    divides_ok( [ record_ids(@{$r{senior}}) ], [ record_ids(@{$r{junior}}) ],
		[ record_ids(@{$r{valid}}) ], "senior and junior make up the valid ones" );
    
    # The occurrences identified as junior synonyms had no 'difference', and those
    # identified as invalid names gave only 'species not entered'.
    
    all_ok( $r{invalid}, sub { ($_[0]{tdf} // '') =~ $INVALID },
	    "the difference of each invalid one gives the reason" );
    all_ok( $r{junior}, sub { ($_[0]{tdf} // '') =~ $JUNIOR },
	    "the difference of each junior one gives the reason" );
    all_ok( $r{senior}, sub { ($_[0]{tdf} // '') !~ /$INVALID|$JUNIOR/ },
	    "the difference of no senior one gives such a reason" );
};


# Check the parameter 'idreso'. Each resolution gives occurrences identified at least
# that precisely, and the lumped ones give one occurrence per genus and collection.

subtest 'idreso' => sub {
    
    my %r;
    
    foreach my $reso ( qw(species genus family lump_genus) )
    {
	$r{$reso} = [ $T->fetch_records("/occs/list.json?base_name=$FAMILY&idreso=$reso" .
					"&show=ident,class", "idreso=$reso") ];
    }
    
    my @all = $T->fetch_records("/occs/list.json?base_name=$FAMILY&show=ident,class", "all");
    
    return unless @all;
    
    subset_ok( [ record_ids(@{$r{species}}) ], [ record_ids(@{$r{genus}}) ],
	       "species is a subset of genus" );
    subset_ok( [ record_ids(@{$r{genus}}) ], [ record_ids(@{$r{family}}) ],
	       "genus is a subset of family" );
    subset_ok( [ record_ids(@{$r{family}}) ], [ record_ids(@all) ], "family is a subset of all" );
    all_ok( $r{species}, sub { $_[0]{rnk} <= 3 }, "idreso=species gives species" );
    all_ok( $r{genus}, sub { $_[0]{rnk} <= 5 }, "idreso=genus gives genera or below" );
    
    my %lumped;
    $lumped{"$_->{cid} $_->{gnl}"}++ foreach @{$r{lump_genus}};
    
    ok( ! grep( { $_ > 1 } values %lumped ),
	"idreso=lump_genus gives one occurrence per genus and collection" );
    same_set_ok( [ keys %lumped ], [ map { "$_->{cid} $_->{gnl}" } @{$r{genus}} ],
		 "and every genus and collection of idreso=genus" );
};


# Check the parameter 'idqual'. 'certain' and 'uncertain' divide the occurrences, and
# 'new' gives the new taxa.

subtest 'idqual' => sub {
    
    my %r;
    
    foreach my $qual ( qw(any certain uncertain new) )
    {
	$r{$qual} = [ fetch_any("/occs/list.json?base_name=$FAMILY&idqual=$qual&show=ident",
				"idqual=$qual") ];
    }
    
    return unless @{$r{any}};
    
    divides_ok( [ record_ids(@{$r{certain}}) ], [ record_ids(@{$r{uncertain}}) ],
		[ record_ids(@{$r{any}}) ], "certain and uncertain make up all" );
    
    my $uncertain = qr{cf\.|aff\.|\?|"|sensu lato|informal|ex gr\.};
    
    all_ok( $r{uncertain}, sub { join(' ', map { $_[0]{$_} // '' } qw(rsg rsf rss)) =~ $uncertain },
	    "every uncertain one has an uncertain modifier" );
    all_ok( $r{new}, sub { join(' ', map { $_[0]{$_} // '' } qw(rsg rsf rss)) =~ /n\. / },
	    "every new one has a new taxon modifier" );
};


# Check the parameters 'pres' and 'extant'. The kinds of preservation divide the
# occurrences, and are flagged; extant=yes and extant=no do not overlap.

subtest 'pres and extant' => sub {
    
    my %r;
    
    foreach my $pres ( qw(all regular form ichno) )
    {
	$r{$pres} = [ fetch_any("/occs/list.json?base_name=$PRES_TAXON&pres=$pres&show=pres",
				"pres=$pres") ];
    }
    
    return unless @{$r{all}};
    
    my @default = $T->fetch_records("/occs/list.json?base_name=$PRES_TAXON", "default");
    
    same_set_ok( [ record_ids(@default) ], [ record_ids(@{$r{all}}) ], "the default is pres=all" );
    same_set_ok( [ record_ids(@{$r{regular}}, @{$r{form}}, @{$r{ichno}}) ],
		 [ record_ids(@{$r{all}}) ], "regular, form, and ichno make up all" );
    ok( @{$r{form}} && @{$r{ichno}}, "there are form taxa and ichnotaxa" );
    all_ok( $r{form}, sub { ($_[0]{flg} // '') =~ /F/ }, "form taxa are flagged 'F'" );
    all_ok( $r{ichno}, sub { ($_[0]{flg} // '') =~ /I/ }, "ichnotaxa are flagged 'I'" );
    all_ok( $r{regular}, sub { ($_[0]{flg} // '') !~ /[FI]/ }, "the others are not" );
    
    my @two = $T->fetch_records("/occs/list.json?base_name=$PRES_TAXON&pres=form,ichno",
				"pres=form,ichno");
    
    same_set_ok( [ record_ids(@two) ], [ record_ids(@{$r{form}}, @{$r{ichno}}) ],
		 "two values give the occurrences of both" );
    
    my @yes = fetch_any("/occs/list.json?base_name=$FAMILY&extant=yes", "extant=yes");
    my @no = fetch_any("/occs/list.json?base_name=$FAMILY&extant=no", "extant=no");
    my @all = $T->fetch_records("/occs/list.json?base_name=$FAMILY", "all");
    
    ok( @yes && @no, "extant=yes and extant=no both give occurrences" );
    subset_ok( [ record_ids(@yes, @no) ], [ record_ids(@all) ], "they are among all" );
    
    my %yes = map { $_ => 1 } record_ids(@yes);
    
    ok( ! grep( { $yes{$_} } record_ids(@no) ), "and they do not overlap" );
};


# Check the selection by age. The ages of an interval give the same occurrences as its
# name, and the time rules select more or fewer of them.

subtest 'ages and timerule' => sub {
    
    my ($interval) = $T->fetch_records("/intervals/single.json?name=$INTERVAL", "interval");
    
    return unless $interval;
    
    my ($early, $late) = ($interval->{eag}, $interval->{lag});
    
    my @name = $T->fetch_records("/occs/list.json?base_name=$FAMILY&interval=$INTERVAL",
				 "interval");
    my @ages = $T->fetch_records("/occs/list.json?base_name=$FAMILY&max_ma=$early&min_ma=$late",
				 "max_ma and min_ma");
    my @id = $T->fetch_records("/occs/list.json?base_name=$FAMILY&interval_id=$interval->{oid}",
			       "interval_id");
    
    same_set_ok( [ record_ids(@ages) ], [ record_ids(@name) ],
		 "the ages of the interval give the same as its name" );
    same_set_ok( [ record_ids(@id) ], [ record_ids(@name) ], "interval_id gives the same" );
    
    my %r;
    
    foreach my $rule ( qw(contain major buffer overlap) )
    {
	$r{$rule} = [ $T->fetch_records("/occs/list.json?base_name=$FAMILY&interval=$INTERVAL" .
					"&timerule=$rule", "timerule=$rule") ];
    }
    
    same_set_ok( [ record_ids(@{$r{major}}) ], [ record_ids(@name) ], "the default is major" );
    subset_ok( [ record_ids(@{$r{contain}}) ], [ record_ids(@{$r{major}}) ],
	       "contain is a subset of major" );
    subset_ok( [ record_ids(@{$r{major}}) ], [ record_ids(@{$r{overlap}}) ],
	       "major is a subset of overlap" );
    
    # The rule 'buffer' (undocumented) leaves out ranges that extend more than a buffer
    # beyond the interval, even if most of the range is in it.
    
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


# Check the date and person filters on the occurrence records.

subtest 'dates and people' => sub {
    
    my @all = $T->fetch_records("/occs/list.json?base_name=$FAMILY&show=ent,crmod", "all");
    
    return unless @all;
    
    my @ids = record_ids(@all);
    
    foreach my $f ( [ 'occs_created_before=2010', 'occs_created_after=2010' ],
		    [ 'occs_modified_before=2015', 'occs_modified_after=2015' ] )
    {
	my ($before, $after) = @$f;
	
	my @b = fetch_any("/occs/list.json?base_name=$FAMILY&$before", $before);
	my @a = fetch_any("/occs/list.json?base_name=$FAMILY&$after", $after);
	
	divides_ok( [ record_ids(@b) ], [ record_ids(@a) ], \@ids, "$before and $after make up all" );
    }
    
    all_ok( [ fetch_any("/occs/list.json?base_name=$FAMILY&occs_created_after=2010&show=crmod",
			"created after") ], sub { $_[0]{dcr} ge '2010' },
	    "occs_created_after gives occurrences created after the date" );
    
    # Use the person who authorized the most of these occurrences.
    
    my %count;
    $count{$_->{ati}}++ foreach grep { $_->{ati} } @all;
    my ($person) = sort { $count{$b} <=> $count{$a} } keys %count;
    
    ok( $person, "found a person who authorized some of the occurrences" ) || return;
    
    my %r;
    
    foreach my $param ( qw(authorized entered modified touched authent) )
    {
	$r{$param} = [ fetch_any("/occs/list.json?base_name=$FAMILY&occs_${param}_by=$person",
				 "occs_${param}_by") ];
    }
    
    my @not = fetch_any("/occs/list.json?base_name=$FAMILY&occs_authorized_by=!$person",
			"negated");
    
    same_set_ok( [ record_ids(@{$r{authorized}}) ], [ record_ids(grep { $_->{ati} eq $person } @all) ],
		 "occs_authorized_by gives the occurrences authorized by that person" );
    same_set_ok( [ record_ids(@{$r{entered}}) ], [ record_ids(grep { $_->{eni} eq $person } @all) ],
		 "occs_entered_by gives the occurrences entered by that person" );
    same_set_ok( [ record_ids(@{$r{modified}}) ],
		 [ record_ids(grep { ($_->{mdi} // '') eq $person } @all) ],
		 "occs_modified_by gives the occurrences modified by that person" );
    same_set_ok( [ record_ids(@{$r{touched}}) ],
		 [ record_ids(@{$r{authorized}}, @{$r{entered}}, @{$r{modified}}) ],
		 "occs_touched_by gives the occurrences of all three" );
    same_set_ok( [ record_ids(@{$r{authent}}) ],
		 [ record_ids(@{$r{authorized}}, @{$r{entered}}) ],
		 "occs_authent_by gives the occurrences authorized or entered by that person" );
    divides_ok( [ record_ids(@{$r{authorized}}) ], [ record_ids(@not) ], \@ids,
		"occs_authorized_by and its negation make up all" );
};


# Check that the parameters shared with colls/list select the occurrences of the
# collections that colls/list selects with them.

subtest 'collection parameters' => sub {
    
    foreach my $params ( "cc=FR", "continent=EUR", "interval=$INTERVAL", "envtype=terrestrial",
			 "lithology=siliciclastic", "lngmin=-120&lngmax=-100&latmin=30&latmax=50",
			 "formation=$FORMATION", "max_ma=10&min_ma=5" )
    {
	my @occs = $T->fetch_records("/occs/list.json?base_name=$FAMILY&$params", "occs $params");
	my @colls = $T->fetch_records("/colls/list.json?base_name=$FAMILY&$params", "colls $params");
	
	same_set_ok( [ map { $_->{cid} } @occs ], [ map { $_->{oid} } @colls ],
		     "$params selects the occurrences of the collections colls/list selects" );
    }
    
    # A geographic cluster, given by the block 'bin', selects the occurrences in it.
    
    my @binned = $T->fetch_records("/occs/list.json?base_name=$FAMILY&show=bin", "show=bin");
    my %count;
    $count{$_->{lv2}}++ foreach grep { $_->{lv2} } @binned;
    my ($cluster) = sort { $count{$b} <=> $count{$a} } keys %count;
    
    ok( $cluster, "found a cluster" ) || return;
    
    my @clust = $T->fetch_records("/occs/list.json?base_name=$FAMILY&clust_id=$cluster",
				  "clust_id");
    
    same_set_ok( [ record_ids(@clust) ], [ record_ids(grep { ($_->{lv2} // '') eq $cluster }
							   @binned) ],
		 "clust_id selects the occurrences in that cluster" );
};


# Check the output blocks. With each block, the same occurrences must be returned, and
# the block must add its fields. 'acconly' leaves out the identified names.

subtest 'output blocks' => sub {
    
    my @base = $T->fetch_records("/occs/list.json?base_name=$FAMILY", "base");
    
    return unless @base;
    
    my @ids = record_ids(@base);
    
    foreach my $block ( sort keys %BLOCK_FIELD )
    {
	my $field = $BLOCK_FIELD{$block};
	
	my @r = $T->fetch_records("/occs/list.json?base_name=$FAMILY&show=$block", "show=$block");
	
	same_set_ok( [ record_ids(@r) ], \@ids, "show=$block gives the same occurrences" );
	ok( grep( { defined $_->{$field} && $_->{$field} ne '' } @r ),
	    "show=$block adds the field '$field'" );
    }
    
    my @plant = $T->fetch_records("/occs/list.json?base_name=$PLANT_TAXON&show=plant",
				  "show=plant");
    
    ok( grep( { $_->{pl1} } @plant ), "show=plant adds the field 'pl1' for plants" );
    
    my @etbasis = $T->fetch_records("/occs/list.json?base_name=$FAMILY&show=ecospace,etbasis",
				    "show=etbasis");
    
    ok( grep( { $_->{jevb} } @etbasis ), "show=etbasis adds the field 'jevb'" );
    
    my @acc = $T->fetch_records("/occs/list.json?base_name=$FAMILY&show=acconly", "acconly");
    
    same_set_ok( [ record_ids(@acc) ], \@ids, "show=acconly gives the same occurrences" );
    ok( ! grep( { $_->{idn} || $_->{tdf} } @acc ), "and leaves out the identified names" );
    
    # occs/single gives the same blocks.
    
    my $id = $base[0]{oid};
    my ($single) = $T->fetch_records("/occs/single.json?id=$id&show=full", "single full");
    my ($list) = $T->fetch_records("/occs/list.json?id=$id&show=full", "list full");
    
    is_deeply( $single, $list, "occs/single gives the same values as occs/list with show=full" );
};


# Check the parameter 'order'. Each value must order the occurrences by the
# corresponding field, in the default direction and with '.asc' and '.desc'. The values
# 'max_ma', 'min_ma', and 'geogroup' got a 400 response.

subtest 'order' => sub {
    
    foreach my $order ( sort keys %ORDER )
    {
	my ($key, $numeric, $default) = @{$ORDER{$order}};
	
	foreach my $suffix ( '', '.asc', '.desc' )
	{
	    my $dir = $suffix ? substr($suffix, 1) : $default;
	    
	    my @r = $T->fetch_records("/occs/list.json?base_name=$FAMILY&order=$order$suffix" .
				      "&show=ident,coll,loc,strat,crmod", "order=$order$suffix");
	    
	    my @values = grep { defined } map { $key->($_) } @r;
	    
	    my @wrong = grep {
		my $c = $numeric ? $values[$_] - $values[$_-1] : $values[$_] cmp $values[$_-1];
		$dir eq 'asc' ? $c < -1e-6 : $c > 1e-6 } 1..$#values;
	    
	    ok( @values > 1 && ! @wrong, "order=$order$suffix gives the occurrences in $dir order" ) ||
		diag("    out of order at position " . ($wrong[0] // '?'));
	}
    }
    
    foreach my $order ( sort keys %GROUP_ORDER )
    {
	my $field = $GROUP_ORDER{$order};
	my %groups;
	
	foreach my $suffix ( '', '.asc', '.desc' )
	{
	    my @r = $T->fetch_records("/occs/list.json?base_name=$FAMILY&order=$order$suffix" .
				      "&show=coll,loc,strat", "order=$order$suffix");
	    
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
    
    # With 'hierarchy', each taxon comes before the taxa it contains.
    
    my @h = $T->fetch_records("/occs/list.json?base_name=$FAMILY&order=hierarchy&show=class",
			      "order=hierarchy");
    my %first;
    $first{$h[$_]{gnl} // ''} //= $_ foreach 0..$#h;
    my @family_level = grep { ! $h[$_]{gnl} } 0..$#h;
    
    ok( @family_level && $family_level[0] < (sort { $a <=> $b } grep { $_ } values %first)[0],
	"order=hierarchy puts the occurrences of the family before those of its genera" );
};


# Check all_records, and the special parameters limit, offset, and count.

subtest 'all_records, limit, offset, count' => sub {
    
    my @r = $T->fetch_records("/occs/list.json?all_records&limit=20&rowcount", "all_records");
    
    is( scalar(@r), 20, "limit=20 gives 20 occurrences" );
    
    cmp_ok( $T->get_meta('last', 'records_found'), '>', 1000000,
	    "rowcount reports the number of occurrences" );
    
    my @o = $T->fetch_records("/occs/list.json?all_records&limit=10&offset=10", "offset");
    
    is_deeply( [ record_ids(@o) ], [ record_ids(@r[10..19]) ], "offset skips the first occurrences" );
    
    my @all = $T->fetch_records("/occs/list.json?base_name=$FAMILY", "base all");
    
    $T->fetch_records("/occs/list.json?base_name=$FAMILY&rowcount&limit=5", "base rowcount");
    
    is( $T->get_meta('last', 'records_found'), scalar(@all),
	"rowcount gives the number of occurrences selected" );
};


# Check occs/byref. It must give the same occurrences as occs/list, grouped by reference,
# and the reference filters must select by the reference.

subtest 'occs/byref' => sub {
    
    my @list = $T->fetch_records("/occs/list.json?base_name=$GENUS", "occs/list");
    my @byref = $T->fetch_records("/occs/byref.json?base_name=$GENUS&show=refattr", "occs/byref");
    
    return unless @list && @byref;
    
    same_set_ok( [ record_ids(@byref) ], [ record_ids(@list) ],
		 "occs/byref gives the same occurrences as occs/list" );
    
    my (%seen, $last, @repeated);
    
    foreach my $r ( @byref )
    {
	push @repeated, $r->{rid} if $r->{rid} ne ($last // '') && $seen{$r->{rid}}++;
	$last = $r->{rid};
    }
    
    ok( ! @repeated, "the occurrences of each reference are together" ) ||
	diag("    reference '$repeated[0]' appears twice");
    
    # Use the first author of the reference of the most occurrences.
    
    my %count;
    $count{$_->{aut}}++ foreach grep { $_->{aut} } @byref;
    my ($authors) = sort { $count{$b} <=> $count{$a} } keys %count;
    my ($author) = $authors =~ /^([^\s,]+)/;
    
    my @by_author = $T->fetch_records("/occs/byref.json?base_name=$GENUS&ref_author=$author" .
				      "&show=refattr", "ref_author");
    
    all_ok( \@by_author, sub { $_[0]{aut} =~ /\Q$author/ },
	    "ref_author gives the occurrences of that author's references" );
    subset_ok( [ record_ids(grep { $_->{aut} =~ /^\Q$author/ } @byref) ], [ record_ids(@by_author) ],
	       "including all of those of which they are the first author" );
};


# Check the warnings and errors for bad parameters.

subtest 'bad parameters' => sub {
    
    my @cases = ( [ "occs/list.json?base_name=$FAMILY&foo=bar", '400', qr{parameter 'foo'}i,
		    "unknown parameter" ],
		  [ "occs/list.json?idtype=all", '400', qr{must specify}i, "no selector" ],
		  [ "occs/list.json?base_name=$FAMILY&idtype=foo", '400', qr{idtype}i, "bad idtype" ],
		  [ "occs/list.json?base_name=$FAMILY&idreso=foo", '400', qr{idreso}i, "bad idreso" ],
		  [ "occs/list.json?base_name=$FAMILY&order=foo", '400', qr{order}i, "bad order" ],
		  [ "occs/list.json?base_name=$FAMILY&timerule=foo", '400', qr{timerule}i,
		    "bad timerule" ],
		  [ "occs/single.json", '400', qr{identifier}i, "no identifier" ],
		  [ "occs/single.json?id=999999999", '404', undef, "unknown occurrence" ],
		  [ "occs/display.json", '400', qr{coll_id}i, "occs/display with no collection" ] );
    
    foreach my $c ( @cases )
    {
	my ($url, $code, $error, $label) = @$c;
	
	$T->fetch_nocheck("/$url", $label);
	
	$T->ok_response_code($code, "$label gets a $code response");
	$T->ok_error_like($error, "$label gets the proper error") if $error;
    }
    
    # A bad identifier gets a warning and no records, as for colls/list.
    
    my @bad = fetch_any("/occs/list.json?occ_id=abc", "bad identifier");
    
    ok( ! @bad, "a bad identifier gives no records" );
    $T->ok_warning_like(qr{occ_id}, "and a warning");
    
    # A name that is not in the database gets a warning and no records.
    
    $T->fetch_nocheck("/occs/list.json?base_name=Foobarbazia", "unknown name");
    
    $T->ok_warning_like(qr{Foobarbazia}, "an unknown name gets a warning");
};


# Check that occs/list gives no records for a taxon that has none, rather than an error.

subtest 'empty result' => sub {
    
    my @r = fetch_any("/occs/list.json?base_name=$FAMILY&max_ma=0.0001&min_ma=0", "empty");
    
    is( scalar(@r), 0, "a selection with no occurrences gives none" );
    $T->ok_response_code('200', "and a 200 response");
};
