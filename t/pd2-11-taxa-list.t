# -*- mode: cperl -*-
#
# PBDB 1.2
# --------
#
# The purpose of this file is to test the operation /data1.2/taxa/list, which returns a
# list of taxonomic names, including its selectors, relationships, filters, output
# formats and blocks, ordering, and the special parameters that page and count the
# results.
#
# Added by Claude under the guidance of Michael McClennen, to replace
# pb2-11-taxa-list.t.
#
# These tests run against the live data, so they check that the results are consistent
# with each other and with taxa/single rather than checking exact counts. Each subtest
# fetches everything it needs, and does not depend on the others.

use strict;

use feature 'unicode_strings';
use feature 'fc';

use Test::More tests => 21;

use lib qw(lib ../lib t);

use Tester;
use Unicode::Normalize qw(NFD);


# Use the following taxa in the tests. If these ever become unsuitable, they can be
# replaced with other values here.

my $GENUS = 'Felis';			# a genus
my $GENUS_2 = 'Canis';			# another genus
my $COMMON_ANCESTOR = 'Carnivora';	# their common ancestor
my $FAMILY = 'Felidae';			# a family with junior synonyms and extinct taxa
my $FAMILY_2 = 'Canidae';		# a family with invalid names
my $SUBFAMILY_2 = 'Caninae';		# a subfamily of it
my $PRES_TAXON = 'Ornithopoda';		# a taxon with form taxa and ichnotaxa
my $SENIOR = 'Stegosaurus';		# a genus with junior synonyms
my $JUNIOR = 'Hypsirophus';		# one of them
my $VARIANTS = 'Ranella bufo';		# a species with many name variants
my $MATCH_NAME = 'CANIS %';		# a pattern matching the species of a genus
my $HOMONYM = 'Wexfordia';		# a name used in more than one phylum
my $SELECTOR = 'Mollu';			# a selector that picks one of them
my $SELECTED_PHYLUM = 'Mollusca';	# and its phylum
my $EXCLUSION = 'Gastro:Ficus^Diconoficus';	# a name with a selector and an exclusion
my $EXCLUSION_KEPT = 'Ficus';			# the name it selects
my $EXCLUSION_REMOVED = 'Ficus (Diconoficus)';	# and the name it excludes
my $COMMON_NAME = 'whale';		# the common name of a taxon, in English
my $COMMON_TAXON = 'Cetacea';		# that taxon
my $INTERVAL = 'Miocene';		# an interval in which many of $FAMILY_2 occur

# The kinds of invalid names, which begin the field 'difference' of invalid names.

my $INVALID = qr{^(nomen dubium|nomen nudum|nomen vanum|nomen oblitum|invalid subgroup of)};

# For each output block, a field that it adds to at least one of the taxa of $FAMILY in
# JSON output.

my %BLOCK_FIELD = ( attr => 'att', app => 'fea', common => 'nm2', parent => 'prl',
		    immparent => 'prl', size => 'siz', class => 'fml', classext => 'fmn',
		    phylo => 'fml', genus => 'gnl', subgenus => 'gnl', subcounts => 'spc',
		    ecospace => 'jev', ttaph => 'jco', taphonomy => 'jco', pages => 'pag',
		    type => 'tppr', seq => 'lsq', img => 'img', ref => 'ref',
		    refattr => 'aut', ent => 'eni', entname => 'ent', crmod => 'dcr',
		    full => 'att' );

# For each value of the parameter 'order', a function that returns the value by which
# the taxa are ordered, whether it is compared as a number, and the default direction.

my %ORDER = ( name => [ sub { fold($_[0]{nam}) }, 0, 'asc' ],
	      ref => [ sub { ($_[0]{rid} // '') =~ /(\d+)/ ? $1 : undef }, 1, 'asc' ],
	      firstapp => [ sub { $_[0]{fea} }, 1, 'desc' ],
	      lastapp => [ sub { $_[0]{lla} }, 1, 'desc' ],
	      agespan => [ sub { defined $_[0]{fea} ? $_[0]{fea} - $_[0]{lla} : undef }, 1, 'asc' ],
	      n_occs => [ sub { $_[0]{noc} }, 1, 'desc' ],
	      pubyr => [ sub { ($_[0]{att} // '') =~ /(\d{4})/ ? $1 : undef }, 1, 'desc' ],
	      author => [ sub { ($_[0]{att} // '') =~ /^\(?(.*?)\s+(?:and|et al|\d)/ ? fold($1) : undef },
			  0, 'asc' ],
	      size => [ sub { $_[0]{siz} }, 1, 'desc' ],
	      extsize => [ sub { $_[0]{exs} }, 1, 'desc' ],
	      extant => [ sub { $_[0]{ext} }, 1, 'desc' ],
	      created => [ sub { $_[0]{dcr} }, 0, 'desc' ],
	      modified => [ sub { $_[0]{dmd} }, 0, 'desc' ] );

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


# Return the values of the specified field from a list of records.

sub field_values {
    
    my ($field, @records) = @_;
    
    return map { $_->{$field} } @records;
}


# Return the identifiers of a list of records, including the variant identifier if any.

sub record_ids {
    
    return map { $_->{vid} ? "$_->{oid}/$_->{vid}" : $_->{oid} } @_;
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


# Return a string with case, accents, and trailing spaces removed, so that values can be
# compared the way the database collation compares them.

sub fold {
    
    my $s = NFD(shift // '');
    $s =~ s/\pM//g;
    $s =~ s/\s+$//;
    
    return fc $s;
}


# Return the first record fetched by the specified URL, or an empty hash if there is none.

sub fetch_one {
    
    my ($url, $label) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    my ($r) = $T->fetch_records($url, $label);
    
    return $r || { };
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
    
    my $url = "taxa/list.%s?base_name=$FAMILY&show=attr";
    
    my @txt = $T->fetch_records("/" . sprintf($url, 'txt'), "txt");
    
    return unless @txt;
    
    my @csv = $T->fetch_records("/" . sprintf($url, 'csv'), "csv");
    my @tsv = $T->fetch_records("/" . sprintf($url, 'tsv'), "tsv");
    my @json = $T->fetch_records("/" . sprintf($url, 'json') . "&vocab=pbdb", "json vocab=pbdb");
    
    is_deeply( \@csv, \@txt, "csv gives the same records as txt" );
    is_deeply( \@tsv, \@txt, "tsv gives the same records as txt" );
    
    # JSON leaves out empty fields, which the text formats include.
    
    my @txt_values = map { my $r = $_; +{ map { $_ => $r->{$_} } grep { $r->{$_} ne '' }
					    keys %$r } } @txt;
    
    is_deeply( \@json, \@txt_values, "json vocab=pbdb gives the same values as txt" );
    
    # The XML format is disabled.
    
    $T->fetch_nocheck("/" . sprintf($url, 'xml'), "xml");
    
    $T->ok_response_code('415', "xml gets a 415 response");
};


# Check the selection of taxa by name: more than one name, names that do not match, a
# selector that picks one of two homonyms, and the exclusion of a name.

subtest 'taxon_name' => sub {
    
    my $r = fetch_one("/taxa/list.json?name=$GENUS", "name");
    my $s = fetch_one("/taxa/single.json?name=$GENUS", "taxa/single");
    
    is_deeply( $r, $s, "name gives the record that taxa/single gives" );
    
    my @r2 = $T->fetch_records("/taxa/list.json?taxon_name=$GENUS,$GENUS_2", "two names");
    
    same_set_ok( [ field_values('nam', @r2) ], [ $GENUS, $GENUS_2 ], "two names give both taxa" );
    
    # A name that does not match gets a warning, and the others are still found.
    
    my @r3 = $T->fetch_records("/taxa/list.json?name=notataxon,$GENUS", "one bad name");
    
    same_set_ok( [ field_values('nam', @r3) ], [ $GENUS ], "the other name is found" );
    $T->ok_warning_like(qr{notataxon}, "the bad name gets a warning");
    
    fetch_any("/taxa/list.json?name=notataxon", "only a bad name");
    
    $T->ok_no_records("only a bad name gives no records");
    
    # A selector picks one of two homonyms.
    
    my @h1 = $T->fetch_records("/taxa/list.json?match_name=$HOMONYM&show=class", "homonym");
    my @h2 = $T->fetch_records("/taxa/list.json?match_name=$SELECTOR:$HOMONYM&show=class",
			       "homonym with selector");
    
    cmp_ok( scalar(@h1), '>', 1, "the homonym is found in more than one phylum" );
    ok( @h2 && ! grep( { $_->{phl} ne $SELECTED_PHYLUM } @h2 ),
	"the selector picks the one in $SELECTED_PHYLUM" );
    
    # '^' excludes a name, which is returned with the flag 'E'.
    
    my @e = $T->fetch_records("/taxa/list.json?taxon_name=$EXCLUSION", "exclusion");
    my %flags = map { $_->{nam} => $_->{flg} // '' } @e;
    
    ok( exists $flags{$EXCLUSION_KEPT} && $flags{$EXCLUSION_KEPT} !~ /E/,
	"the selected name does not have the flag 'E'" );
    like( $flags{$EXCLUSION_REMOVED}, qr{E}, "the excluded name has the flag 'E'" );
};


# Check the selection of taxa by a pattern. Every name must match it, and every taxon
# whose name matches must be found.

subtest 'match_name' => sub {
    
    (my $prefix = fold($MATCH_NAME)) =~ s/%$//;
    
    my @r = $T->fetch_records("/taxa/list.json?match_name=$MATCH_NAME", "match_name");
    
    return unless @r;
    
    ok( ! grep( { index(fold($_->{nam}), $prefix) != 0 } @r ), "every name matches the pattern" );
    
    # The names of subgenera, such as 'Canis (Epicyon)', do not match a pattern for
    # species names.
    
    (my $genus = $MATCH_NAME) =~ s/ %$//;
    
    my @c = $T->fetch_records("/taxa/list.json?base_name=$genus&variant=all", "the genus");
    my @matching = grep { index(fold($_->{nam}), $prefix) == 0 && $_->{nam} !~ /^\S+ \(\S+\)$/ } @c;
    
    subset_ok( [ record_ids(@matching) ], [ record_ids(@r) ],
	       "every name in the genus that matches is found" );
    
    # The wildcard '_' matches one character.
    
    my $species = $r[0]{nam};
    (my $pattern = $species) =~ s/^(.*)\w(\w)$/$1_$2/;
    
    my @w = $T->fetch_records("/taxa/list.json?match_name=$pattern", "match_name with '_'");
    
    ok( grep( { $_->{nam} eq $species } @w ), "'_' matches one character" );
};


# Check the selection of a subtree by name and identifier, the flag 'B', more than one
# base, and the exclusion of a subtree.

subtest 'base_name and base_id' => sub {
    
    my @r = $T->fetch_records("/taxa/list.json?base_name=$FAMILY", "base_name");
    
    return unless @r;
    
    my ($base) = grep { $_->{nam} eq $FAMILY } @r;
    my @flagged = grep { ($_->{flg} // '') =~ /B/ } @r;
    
    ok( $base, "the base taxon is included" ) || return;
    ok( @flagged == 1 && $flagged[0] eq $base, "only the base taxon has the flag 'B'" );
    
    my @a = $T->fetch_records("/taxa/list.json?name=$FAMILY&rel=all_children", "rel=all_children");
    my @i = $T->fetch_records("/taxa/list.json?base_id=$base->{oid}", "base_id");
    
    same_set_ok( [ record_ids(@a) ], [ record_ids(@r) ], "rel=all_children gives the same taxa" );
    same_set_ok( [ record_ids(@i) ], [ record_ids(@r) ], "base_id gives the same taxa" );
    
    # The default order is hierarchical, so that each taxon follows its parent.
    
    my %position;
    @position{ field_values('oid', @r) } = 0..$#r;
    
    my @early = grep { defined $_->{par} && defined $position{$_->{par}} &&
			   $position{$_->{par}} > $position{$_->{oid}} } @r;
    
    ok( ! @early, "each taxon follows its parent" ) ||
	diag("    for example '$early[0]{nam}'");
    
    # Two bases give the taxa of both, and both have the flag 'B'.
    
    my @g1 = $T->fetch_records("/taxa/list.json?base_name=$GENUS", "base $GENUS");
    my @g2 = $T->fetch_records("/taxa/list.json?base_name=$GENUS_2", "base $GENUS_2");
    my @g = $T->fetch_records("/taxa/list.json?base_name=$GENUS,$GENUS_2", "two bases");
    
    same_set_ok( [ record_ids(@g) ], [ record_ids(@g1, @g2) ], "two bases give the taxa of both" );
    same_set_ok( [ field_values('nam', grep { ($_->{flg} // '') =~ /B/ } @g) ],
		 [ $GENUS, $GENUS_2 ], "both bases have the flag 'B'" );
    
    # '^' and exclude_id leave out a subtree.
    
    my @f = $T->fetch_records("/taxa/list.json?base_name=$FAMILY_2", "base $FAMILY_2");
    
    # The subtree is complete: the parent and the accepted name of every taxon in it are
    # also in it, except the parent of the base taxon. $FAMILY_2 has invalid names and
    # junior synonyms.
    # [Added by Claude under the guidance of Michael McClennen, from
    # pb2-15-taxa-parentmatch.t]
    
    my %in_subtree = map { $_->{oid} => 1 } @f;
    my @no_parent = grep { $_->{par} && ! $in_subtree{$_->{par}} && $_->{nam} ne $FAMILY_2 } @f;
    my @no_accepted = grep { $_->{acc} && ! $in_subtree{$_->{acc}} } @f;
    
    ok( ! @no_parent, "the parent of every taxon in the subtree is in it" ) ||
	diag("    for example '$no_parent[0]{nam}'");
    ok( ! @no_accepted, "the accepted name of every taxon in the subtree is in it" ) ||
	diag("    for example '$no_accepted[0]{nam}'");
    my @s = $T->fetch_records("/taxa/list.json?base_name=$SUBFAMILY_2", "base $SUBFAMILY_2");
    my @x = $T->fetch_records("/taxa/list.json?base_name=$FAMILY_2^$SUBFAMILY_2", "'^'");
    
    my %excluded = map { $_ => 1 } record_ids(@s);
    my @rest = grep { ! $excluded{$_} } record_ids(@f);
    
    same_set_ok( [ record_ids(@x) ], \@rest, "'^' leaves out the subtree" );
    
    my ($sub) = grep { $_->{nam} eq $SUBFAMILY_2 } @s;
    
    if ( $sub )
    {
	my @xi = $T->fetch_records("/taxa/list.json?base_name=$FAMILY_2&exclude_id=$sub->{oid}",
				   "exclude_id");
	
	same_set_ok( [ record_ids(@xi) ], \@rest, "exclude_id leaves out the subtree" );
    }
};


# Check the selection of taxa by identifier, including variant identifiers.

subtest 'taxon_id' => sub {
    
    my @n = $T->fetch_records("/taxa/list.json?name=$GENUS,$GENUS_2", "names");
    
    return unless @n == 2;
    
    my $ids = join(',', field_values('oid', @n));
    
    my @i = $T->fetch_records("/taxa/list.json?id=$ids", "id");
    my @t = $T->fetch_records("/taxa/list.json?taxon_id=$ids", "taxon_id");
    
    same_set_ok( [ record_ids(@i) ], [ record_ids(@n) ], "id gives the same taxa as the names" );
    same_set_ok( [ record_ids(@t) ], [ record_ids(@n) ], "taxon_id gives the same taxa" );
    
    # A variant identifier gives that variant.
    
    my @v = $T->fetch_records("/taxa/list.json?name=$VARIANTS&rel=variants", "variants");
    my ($variant) = grep { $_->{vid} } @v;
    
    if ( ok( $variant, "found a variant to test" ) )
    {
	my $r = fetch_one("/taxa/list.json?id=$variant->{vid}", "variant id");
	
	is( $r->{nam}, $variant->{nam}, "a variant identifier gives that variant" );
    }
};


# Check the relationships of the parameter 'rel'.

subtest 'relationships' => sub {
    
    # The variants of a name all belong to the same taxon. 'current' gives its accepted
    # spelling, which does not have the flag 'V', and 'exact' the name given.
    
    my @v = $T->fetch_records("/taxa/list.json?name=$VARIANTS&rel=variants", "rel=variants");
    my $c = fetch_one("/taxa/list.json?name=$VARIANTS&rel=current", "rel=current");
    my $e = fetch_one("/taxa/list.json?name=$VARIANTS&rel=exact", "rel=exact");
    
    cmp_ok( scalar(@v), '>', 1, "rel=variants gives more than one name" );
    ok( ! grep( { $_->{oid} ne $c->{oid} } @v ), "the variants all belong to the same taxon" );
    ok( $c->{oid} && ($c->{flg} // '') !~ /V/, "rel=current gives the accepted spelling" );
    is( $e->{nam}, $VARIANTS, "rel=exact gives the name given" );
    
    # 'senior' and 'accepted' give the senior synonym of a junior synonym, and
    # 'synonyms' gives the junior synonyms of a senior one.
    
    my $sen = fetch_one("/taxa/list.json?name=$JUNIOR&rel=senior", "rel=senior");
    my $acc = fetch_one("/taxa/list.json?name=$JUNIOR&rel=accepted", "rel=accepted");
    my @syn = $T->fetch_records("/taxa/list.json?name=$SENIOR&rel=synonyms", "rel=synonyms");
    
    is( $sen->{nam}, $SENIOR, "rel=senior gives the senior synonym" );
    is( $acc->{nam}, $SENIOR, "rel=accepted gives it too" );
    ok( grep( { $_->{nam} eq $JUNIOR } @syn ), "rel=synonyms includes the junior synonym" );
    ok( ! grep( { ($_->{acc} // $_->{oid}) ne $sen->{oid} } @syn ),
	"and they are all synonyms of the senior one" );
    
    # 'children' gives the taxa whose parent is the base, and 'all_children' the subtree.
    
    my $base = fetch_one("/taxa/list.json?name=$FAMILY", "base");
    my @ch = $T->fetch_records("/taxa/list.json?name=$FAMILY&rel=children", "rel=children");
    
    ok( @ch && ! grep( { $_->{par} ne $base->{oid} } @ch ), "rel=children gives the children" );
    
    # 'parent', 'immpar', and 'senpar' give the parent, and 'all_parents' all the
    # ancestors, starting at the top. 'common' gives the common ancestor.
    
    my $g = fetch_one("/taxa/list.json?name=$GENUS", "genus");
    
    foreach my $rel ( 'parent', 'immpar', 'senpar' )
    {
	my $p = fetch_one("/taxa/list.json?name=$GENUS&rel=$rel", "rel=$rel");
	
	is( $p->{oid}, $g->{par}, "rel=$rel gives the parent" );
    }
    
    my @ap = $T->fetch_records("/taxa/list.json?name=$GENUS&rel=all_parents", "rel=all_parents");
    my @ap2 = $T->fetch_records("/taxa/list.json?name=$GENUS_2&rel=all_parents",
				"rel=all_parents 2");
    
    ok( grep( { $_->{oid} eq $g->{par} } @ap ), "rel=all_parents includes the parent" );
    ok( @ap && ! $ap[0]{par}, "and starts at the top" );
    
    my $common = fetch_one("/taxa/list.json?name=$GENUS,$GENUS_2&rel=common", "rel=common");
    
    is( $common->{nam}, $COMMON_ANCESTOR, "rel=common gives the common ancestor" );
    ok( grep( { $_->{oid} eq $common->{oid} } @ap ) && grep( { $_->{oid} eq $common->{oid} } @ap2 ),
	"which is an ancestor of both" );
    
    # 'immediate' leaves out the taxa that are in the subtree only through a junior
    # synonym.
    
    my @all = $T->fetch_records("/taxa/list.json?base_name=$SENIOR", "base");
    my @imm = $T->fetch_records("/taxa/list.json?base_name=$SENIOR&immediate", "immediate");
    
    subset_ok( [ record_ids(@imm) ], [ record_ids(@all) ], "'immediate' selects some of the subtree" );
};


# Check that 'variant=all' adds the other variants of each name.

subtest 'variant=all' => sub {
    
    my @r = $T->fetch_records("/taxa/list.json?base_name=$GENUS", "base");
    my @v = $T->fetch_records("/taxa/list.json?base_name=$GENUS&variant=all", "variant=all");
    
    my %base = map { $_ => 1 } record_ids(@r);
    my %taxa = map { $_ => 1 } field_values('oid', @r);
    my @added = grep { ! $base{(record_ids($_))[0]} } @v;
    
    subset_ok( [ record_ids(@r) ], [ record_ids(@v) ], "variant=all includes every name" );
    cmp_ok( scalar(@added), '>', 0, "and adds others" );
    ok( ! grep( { ! $taxa{$_->{oid}} || ($_->{flg} // '') !~ /V/ } @added ),
	"which are variants of the same taxa" );
};


# Check the parameter 'taxon_status'. The values divide the taxa as follows: 'all' into
# 'valid' and 'invalid', 'valid' into 'accepted' and 'junior'. 'senior' is the same as
# 'accepted'.

subtest 'taxon_status' => sub {
    
    my %r;
    
    foreach my $status ( qw(all valid invalid accepted senior junior) )
    {
	$r{$status} = [ $T->fetch_records("/taxa/list.json?base_name=$FAMILY_2" .
					  "&taxon_status=$status", "taxon_status=$status") ];
    }
    
    my %ids = map { $_ => [ record_ids(@{$r{$_}}) ] } keys %r;
    
    divides_ok( $ids{valid}, $ids{invalid}, $ids{all}, "valid and invalid make up all" );
    divides_ok( $ids{accepted}, $ids{junior}, $ids{valid}, "accepted and junior make up valid" );
    same_set_ok( $ids{senior}, $ids{accepted}, "senior is the same as accepted" );
    
    ok( ! grep( { $_->{tdf} } @{$r{accepted}} ), "accepted taxa have no difference" );
    ok( ! grep( { ($_->{tdf} // '') !~ /synonym|replaced/ } @{$r{junior}} ),
	"junior taxa are synonyms" );
    ok( ! grep( { ($_->{tdf} // '') !~ $INVALID } @{$r{invalid}} ),
	"invalid taxa have the kind of invalidity" ) ||
	    diag("    for example '" . (grep { ($_->{tdf} // '') !~ $INVALID } @{$r{invalid}})[0]{tdf} . "'");
};


# Check the parameters 'rank', 'extant', and 'pres'.

subtest 'rank, extant, pres' => sub {
    
    my %RANK = ( 'genus' => [5], 'species' => [3], 'min_genus-max_family' => [5..9],
		 'above_genus' => [6..30], 'below_family' => [1..8] );
    
    foreach my $rank ( sort keys %RANK )
    {
	my %ok = map { $_ => 1 } @{$RANK{$rank}};
	
	my @r = $T->fetch_records("/taxa/list.json?base_name=$FAMILY_2&rank=$rank", "rank=$rank");
	
	ok( @r && ! grep( { ! $ok{$_->{rnk}} } @r ), "rank=$rank gives only those ranks" );
    }
    
    # 'extant' divides the taxa whose extancy is known.
    
    my @all = $T->fetch_records("/taxa/list.json?base_name=$FAMILY", "all");
    my @yes = $T->fetch_records("/taxa/list.json?base_name=$FAMILY&extant=yes", "extant=yes");
    my @no = $T->fetch_records("/taxa/list.json?base_name=$FAMILY&extant=no", "extant=no");
    
    divides_ok( [ record_ids(@yes) ], [ record_ids(@no) ],
		[ record_ids(grep { defined $_->{ext} } @all) ],
		"extant=yes and extant=no make up the taxa whose extancy is known" );
    ok( ! grep( { $_->{ext} ne '1' } @yes ), "extant=yes gives extant taxa" );
    ok( ! grep( { $_->{ext} ne '0' } @no ), "extant=no gives extinct taxa" );
    
    # 'pres' selects regular taxa, form taxa, and ichnotaxa. A taxon may be both a form
    # taxon and an ichnotaxon.
    
    my %p;
    
    foreach my $pres ( qw(all regular form ichno) )
    {
	$p{$pres} = [ record_ids($T->fetch_records("/taxa/list.json?base_name=$PRES_TAXON" .
						   "&pres=$pres", "pres=$pres")) ];
    }
    
    same_set_ok( [ @{$p{regular}}, @{$p{form}}, @{$p{ichno}} ], $p{all},
		 "regular, form, and ichno make up all" );
    
    my %regular = map { $_ => 1 } @{$p{regular}};
    
    ok( ! grep( { $regular{$_} } @{$p{form}}, @{$p{ichno}} ),
	"regular taxa are neither form taxa nor ichnotaxa" );
};


# Check the parameters that select taxa by age: max_ma, min_ma, interval, interval_id. A
# taxon is selected if its range overlaps the range given. Also check 'depth'.

subtest 'ages and depth' => sub {
    
    my @all = $T->fetch_records("/taxa/list.json?base_name=$FAMILY_2&show=app", "all");
    
    my @apps = grep { defined $_->{fea} } @all;
    
    foreach my $f ( [ 'max_ma=20', sub { $_[0]{lla} <= 20 } ],
		    [ 'min_ma=20', sub { $_[0]{fea} >= 20 } ],
		    [ 'max_ma=20&min_ma=10', sub { $_[0]{lla} <= 20 && $_[0]{fea} >= 10 } ] )
    {
	my ($filter, $overlaps) = @$f;
	
	my @r = $T->fetch_records("/taxa/list.json?base_name=$FAMILY_2&$filter", $filter);
	
	same_set_ok( [ record_ids(@r) ], [ record_ids(grep { $overlaps->($_) } @apps) ],
		     "$filter selects the taxa whose ranges overlap" );
    }
    
    my $interval = fetch_one("/intervals/single.json?name=$INTERVAL", "interval");
    
    my @n = $T->fetch_records("/taxa/list.json?base_name=$FAMILY_2&interval=$INTERVAL",
			      "interval");
    my @i = $T->fetch_records("/taxa/list.json?base_name=$FAMILY_2&interval_id=$interval->{oid}",
			      "interval_id");
    
    same_set_ok( [ record_ids(@i) ], [ record_ids(@n) ], "interval_id selects the same taxa" );
    
    my @m = $T->fetch_records("/taxa/list.json?base_name=$FAMILY_2&max_ma=$interval->{eag}" .
			      "&min_ma=$interval->{lag}", "the interval's bounds");
    
    same_set_ok( [ record_ids(@n) ], [ record_ids(@m) ],
		 "interval selects the same taxa as its bounds" );
    
    # depth=1 gives the base and its children.
    
    my $base = fetch_one("/taxa/list.json?name=$FAMILY", "base");
    my @ch = $T->fetch_records("/taxa/list.json?name=$FAMILY&rel=children", "children");
    my @d = $T->fetch_records("/taxa/list.json?base_name=$FAMILY&depth=1", "depth=1");
    my @d2 = $T->fetch_records("/taxa/list.json?base_name=$FAMILY&depth=2", "depth=2");
    
    same_set_ok( [ record_ids(@d) ], [ record_ids($base, @ch) ],
		 "depth=1 gives the base and its children" );
    subset_ok( [ record_ids(@d) ], [ record_ids(@d2) ], "depth=2 includes them" );
    
    $T->fetch_nocheck("/taxa/list.json?name=$FAMILY&depth=1", "depth without base");
    
    $T->ok_response_code('400', "depth without base_name gets a 400 response");
};


# Check that 'published' divides the taxa.

subtest 'published' => sub {
    
    my @all = $T->fetch_records("/taxa/list.json?base_name=$FAMILY_2", "all");
    my @yes = $T->fetch_records("/taxa/list.json?base_name=$FAMILY_2&published=yes",
				"published=yes");
    my @no = $T->fetch_records("/taxa/list.json?base_name=$FAMILY_2&published=no",
			       "published=no");
    
    divides_ok( [ record_ids(@yes) ], [ record_ids(@no) ], [ record_ids(@all) ],
		"published=yes and published=no make up all" );
};


# Check that 'taxon_author' and 'taxon_pubyr' select the taxa whose attribution matches,
# using the attributions of all the taxa of a family to decide which should be selected.
# A last name must be the only author, the first of two or more, or the second of two. A
# value with 'and' or 'et al.' must match the whole author list.
# [Added by Claude under the guidance of Michael McClennen]

subtest 'taxon_author and taxon_pubyr' => sub {
    
    my @all = $T->fetch_records("/taxa/list.json?base_name=$FAMILY_2&show=attr", "all");
    
    return unless @all;
    
    my %author = map { record_ids($_) => attr_author($_->{att}) } @all;
    my %year = map { record_ids($_) => attr_year($_->{att}) } @all;
    
    # Choose a name that is the first of several authors, and the second of a pair.
    
    my ($first) = map { /^(\S+) et al[.]$/ ? $1 : () } sort values %author;
    my ($pair) = grep { / and / } sort values %author;
    my ($second) = $pair =~ / and (.*)/;
    
    ok( $first && $second, "found authors for the test" ) || return;
    
    my @cases = ( [ $first, sub { author_matches($_[0], $first) } ],
		  [ $second, sub { author_matches($_[0], $second) } ],
		  [ "$first et al.", sub { fold($_[0]) eq fold("$first et al.") } ],
		  [ $pair, sub { fold($_[0]) eq fold($pair) } ],
		  [ "$first,$second", sub { author_matches($_[0], $first) ||
						author_matches($_[0], $second) } ] );
    
    foreach my $c ( @cases )
    {
	my ($value, $test) = @$c;
	
	my $param = $value =~ s/ /%20/gr;
	my @expected = grep { $test->($author{$_}) } keys %author;
	my @r = fetch_any("/taxa/list.json?base_name=$FAMILY_2&taxon_author=$param",
			  "taxon_author=$value");
	
	ok( @expected, "some taxa are expected for taxon_author=$value" );
	same_set_ok( [ record_ids(@r) ], \@expected, "taxon_author=$value selects the right taxa" );
    }
    
    # Check a year, a range given in full and abbreviated, and a range with an author.
    # The year is that of a taxon named by the first author chosen above.
    
    my ($year) = grep { defined } map { $year{$_} }
	grep { author_matches($author{$_}, $first) } sort keys %year;
    
    ok( $year, "found a year for the test" ) || return;
    
    my $decade = substr($year, 0, 3);
    
    my @in_year = grep { ($year{$_} // 0) == $year } keys %year;
    my @in_decade = grep { ($year{$_} // '') =~ /^$decade/ } keys %year;
    
    my @r = fetch_any("/taxa/list.json?base_name=$FAMILY_2&taxon_pubyr=$year", "year");
    same_set_ok( [ record_ids(@r) ], \@in_year, "taxon_pubyr=$year selects the right taxa" );
    
    foreach my $range ( "${decade}0-${decade}9", "${decade}0-9" )
    {
	my @r = fetch_any("/taxa/list.json?base_name=$FAMILY_2&taxon_pubyr=$range", "range");
	same_set_ok( [ record_ids(@r) ], \@in_decade, "taxon_pubyr=$range selects the right taxa" );
    }
    
    my @both = grep { author_matches($author{$_}, $first) && ($year{$_} // '') =~ /^$decade/ }
	keys %author;
    
    ok( @both, "some taxa are expected for the author and range" );
    
    @r = fetch_any("/taxa/list.json?base_name=$FAMILY_2&taxon_author=$first" .
		   "&taxon_pubyr=${decade}0-9", "author and range");
    same_set_ok( [ record_ids(@r) ], \@both, "taxon_author with taxon_pubyr selects both" );
};


# Return the author list and the year from a taxon attribution such as '(Marsh 1877)'.
# [Added by Claude under the guidance of Michael McClennen]

sub attr_author {
    
    my ($att) = @_;
    
    return '' unless defined $att;
    
    $att =~ s/^\(|\)$//g;
    $att =~ s/\s*\d{4}$//;
    
    return $att;
}

sub attr_year {
    
    my ($att) = @_;
    
    return defined $att && $att =~ /(\d{4})\)?$/ ? $1 : undef;
}


# Return true if the specified last name is the only author in the given list, the first
# of two or more, or the second of two.
# [Added by Claude under the guidance of Michael McClennen]

sub author_matches {
    
    my ($authors, $name) = @_;
    
    my $a = fold($authors);
    my $n = fold($name);
    
    return $a eq $n || index($a, "$n and ") == 0 || index($a, "$n et al") == 0 ||
	($a =~ /.* and (.*)/ && $1 eq $n);
}


# Check the parameters that select taxa by the dates and the people who created and
# modified them.

subtest 'dates and people' => sub {
    
    my @all = $T->fetch_records("/taxa/list.json?base_name=$FAMILY_2&show=ent", "all");
    
    return unless @all;
    
    my @ids = record_ids(@all);
    
    foreach my $f ( [ 'taxa_created_before=2010', 'taxa_created_after=2010' ],
		    [ 'taxa_modified_before=2015', 'taxa_modified_after=2015' ] )
    {
	my ($before, $after) = @$f;
	
	my @b = fetch_any("/taxa/list.json?base_name=$FAMILY_2&$before", $before);
	my @a = fetch_any("/taxa/list.json?base_name=$FAMILY_2&$after", $after);
	
	divides_ok( [ record_ids(@b) ], [ record_ids(@a) ], \@ids, "$before and $after make up all" );
    }
    
    # Use the person who authorized the most of these taxa.
    
    my %count;
    $count{$_->{ati}}++ foreach grep { $_->{ati} } @all;
    my ($person) = sort { $count{$b} <=> $count{$a} } keys %count;
    
    ok( $person, "found a person who authorized some of the taxa" ) || return;
    
    my %r;
    
    foreach my $param ( qw(authorized entered modified touched authent) )
    {
	$r{$param} = [ fetch_any("/taxa/list.json?base_name=$FAMILY_2&taxa_${param}_by=$person" .
				 "&show=ent", "taxa_${param}_by") ];
    }
    
    my @not = fetch_any("/taxa/list.json?base_name=$FAMILY_2&taxa_authorized_by=!$person",
			"negated");
    
    same_set_ok( [ record_ids(@{$r{authorized}}) ], [ record_ids(grep { $_->{ati} eq $person } @all) ],
		 "taxa_authorized_by gives the taxa authorized by that person" );
    same_set_ok( [ record_ids(@{$r{entered}}) ], [ record_ids(grep { $_->{eni} eq $person } @all) ],
		 "taxa_entered_by gives the taxa entered by that person" );
    same_set_ok( [ record_ids(@{$r{modified}}) ],
		 [ record_ids(grep { ($_->{mdi} // '') eq $person } @all) ],
		 "taxa_modified_by gives the taxa modified by that person" );
    same_set_ok( [ record_ids(@{$r{touched}}) ],
		 [ record_ids(@{$r{authorized}}, @{$r{entered}}, @{$r{modified}}) ],
		 "taxa_touched_by gives the taxa of all three" );
    same_set_ok( [ record_ids(@{$r{authent}}) ],
		 [ record_ids(@{$r{authorized}}, @{$r{entered}}) ],
		 "taxa_authent_by gives the taxa authorized or entered by that person" );
    divides_ok( [ record_ids(@{$r{authorized}}) ], [ record_ids(@not) ], \@ids,
		"taxa_authorized_by and its negation make up all" );
};


# Check the output blocks. With each block, the same taxa must be returned, and the
# block must add its fields. 'acconly' leaves out the taxa that are not accepted.

subtest 'output blocks' => sub {
    
    my @base = $T->fetch_records("/taxa/list.json?base_name=$FAMILY", "base");
    
    return unless @base;
    
    my @ids = record_ids(@base);
    
    foreach my $block ( sort keys %BLOCK_FIELD )
    {
	my $field = $BLOCK_FIELD{$block};
	
	my @r = $T->fetch_records("/taxa/list.json?base_name=$FAMILY&show=$block", "show=$block");
	
	same_set_ok( [ record_ids(@r) ], \@ids, "show=$block gives the same taxa" );
	ok( grep( { defined $_->{$field} && $_->{$field} ne '' } @r ),
	    "show=$block adds the field '$field'" );
    }
    
    my @acc = $T->fetch_records("/taxa/list.json?base_name=$FAMILY&show=acconly", "acconly");
    my @status = $T->fetch_records("/taxa/list.json?base_name=$FAMILY&taxon_status=accepted",
				   "taxon_status=accepted");
    
    same_set_ok( [ record_ids(@acc) ], [ record_ids(@status) ],
		 "show=acconly gives the accepted taxa" );
    ok( ! grep( { $_->{tdf} || $_->{acc} } @acc ), "and leaves out the accepted name fields" );
    
    # The thumbnails of the images given by 'img' are 64x64 PNG images.
    
    my @img = $T->fetch_records("/taxa/list.json?base_name=$FAMILY&show=img", "show=img");
    my %images = map { $_->{img} => 1 } grep { $_->{img} } @img;
    my @images = (sort keys %images)[0..2];
    
    foreach my $image ( grep { defined } @images )
    {
	my $png = $T->fetch_url("/taxa/thumb.png?id=$image", "thumb $image") || next;
	my $content = $png->content;
	my ($width, $height) = unpack("NN", substr($content, 16, 8));
	
	ok( substr($content, 0, 8) eq "\x89PNG\r\n\x1a\n" && $width == 64 && $height == 64,
	    "the thumbnail $image is a 64x64 PNG image" );
    }
};


# Check the parameter 'order'. Each value must order the taxa by the corresponding
# field, in the default direction and with '.asc' and '.desc'.

subtest 'order' => sub {
    
    foreach my $order ( sort keys %ORDER )
    {
	my ($key, $numeric, $default) = @{$ORDER{$order}};
	
	foreach my $suffix ( '', '.asc', '.desc' )
	{
	    my $dir = $suffix ? substr($suffix, 1) : $default;
	    
	    my @r = $T->fetch_records("/taxa/list.json?base_name=$FAMILY_2&order=$order$suffix" .
				      "&show=app,attr,size,crmod", "order=$order$suffix");
	    
	    my @values = grep { defined } map { $key->($_) } @r;
	    
	    my @wrong = grep {
		my $c = $numeric ? $values[$_] - $values[$_-1] : $values[$_] cmp $values[$_-1];
		$dir eq 'asc' ? $c < -1e-6 : $c > 1e-6 } 1..$#values;
	    
	    ok( @values > 1 && ! @wrong, "order=$order$suffix gives the taxa in $dir order" ) ||
		diag("    out of order at position " . ($wrong[0] // '?'));
	}
    }
};


# Check all_taxa and all_records, and the special parameters limit, offset, and count.

subtest 'all_taxa, limit, offset, count' => sub {
    
    my @r = $T->fetch_records("/taxa/list.json?all_taxa&limit=20&rowcount", "all_taxa");
    
    is( scalar(@r), 20, "limit=20 gives 20 taxa" );
    
    my $count = $T->get_meta('last', 'records_found');
    
    cmp_ok( $count, '>', 100000, "rowcount reports the number of taxa" );
    
    my @o = $T->fetch_records("/taxa/list.json?all_taxa&limit=10&offset=10", "offset");
    
    is_deeply( [ record_ids(@o) ], [ record_ids(@r[10..19]) ], "offset skips the first taxa" );
    
    $T->fetch_records("/taxa/list.json?all_records&limit=1&rowcount", "all_records");
    
    cmp_ok( $T->get_meta('last', 'records_found'), '>', $count,
	    "all_records also includes the variants" );
};


# Check limit, offset, and rowcount with 'match_name', which returns a list of records
# rather than a statement. The count reported was the number of records on the page, and
# with an offset the page was short or empty.
# [Added by Claude under the guidance of Michael McClennen]

subtest 'match_name with limit and offset' => sub {
    
    my $url = "/taxa/list.json?match_name=$MATCH_NAME&order=name";
    
    my @all = $T->fetch_records("$url&limit=all", "all");
    
    ok( @all > 10, "the pattern matches more than 10 taxa" ) || return;
    
    my @r = $T->fetch_records("$url&limit=5&offset=3&rowcount", "offset 3");
    
    is_deeply( [ record_ids(@r) ], [ record_ids(@all[3..7]) ], "offset=3 gives the 4th to 8th" );
    is( $T->get_meta('last', 'records_found'), scalar(@all), "rowcount reports all of them" );
    is( $T->get_meta('last', 'records_returned'), 5, "and 5 returned" );
    
    my $last = scalar(@all) - 2;
    
    @r = $T->fetch_records("$url&limit=5&offset=$last&rowcount", "last page");
    
    is_deeply( [ record_ids(@r) ], [ record_ids(@all[$last..$#all]) ],
	       "the last page gives the last 2" );
    is( $T->get_meta('last', 'records_returned'), 2, "and reports 2 returned" );
};


# Check the selection of taxa by the reference in which they were named.

subtest 'ref_id' => sub {
    
    my $g = fetch_one("/taxa/list.json?name=$GENUS", "genus");
    
    return unless $g->{rid};
    
    my @r = $T->fetch_records("/taxa/list.json?ref_id=$g->{rid}", "ref_id");
    
    ok( grep( { $_->{oid} eq $g->{oid} } @r ), "ref_id finds the taxon" );
    ok( ! grep( { $_->{rid} ne $g->{rid} } @r ), "and only taxa named in that reference" );
};


# Check the lookup of common names.

subtest 'common names' => sub {
    
    my $r = fetch_one("/taxa/list.json?name=$COMMON_NAME&common=EN&show=common", "common=EN");
    
    is( $r->{nam}, $COMMON_TAXON, "common=EN finds the taxon with that common name" );
    is( $r->{nm2}, $COMMON_NAME, "and gives the common name" );
    
    fetch_any("/taxa/list.json?name=$COMMON_NAME", "without common");
    
    $T->ok_no_records("without 'common', a common name finds nothing");
};


# Check that bad parameters get the proper responses.

subtest 'bad parameters' => sub {
    
    my @cases = ( [ "base_name=$FAMILY&foo=bar", qr{parameter 'foo'}i, "unknown parameter" ],
		  [ "rank=genus", qr{must specify}i, "no selector" ],
		  [ "base_name=$FAMILY&rank=foo", qr{rank}i, "bad rank" ],
		  [ "name=$FAMILY&rel=foo", qr{rel}i, "bad rel" ],
		  [ "base_name=$FAMILY&taxon_status=foo", qr{taxon_status}i, "bad taxon_status" ],
		  [ "base_name=$FAMILY&pres=foo", qr{pres}i, "bad pres" ],
		  [ "base_name=$FAMILY&order=foo", qr{order}i, "bad order" ],
		  # [Added by Claude under the guidance of Michael McClennen]
		  [ "base_name=$FAMILY&taxon_pubyr=foo", qr{taxon_pubyr}i, "bad taxon_pubyr" ] );
    
    foreach my $c ( @cases )
    {
	my ($params, $error, $label) = @$c;
	
	$T->fetch_nocheck("/taxa/list.json?$params", $label);
	
	$T->ok_response_code('400', "$label gets a 400 response");
	$T->ok_error_like($error, "$label gets the proper error");
    }
};
