# -*- mode: cperl -*-
#
# PBDB 1.2
# --------
#
# The purpose of this file is to test the operations /data1.2/taxa/opinions, which lists
# the taxonomic opinions about a set of taxa, and /data1.2/opinions/single and
# /data1.2/opinions/list, which return opinions selected by identifier and by the
# properties of the opinions.
#
# Added by Claude under the guidance of Michael McClennen, to replace
# pb2-13-taxa-opinions.t and the opinion tests of pb2-14-taxa-output.t.
#
# These tests run against the live data, so they check that the results are consistent
# with each other and with taxa/list rather than checking exact counts. Each subtest
# fetches everything it needs, and does not depend on the others.

use strict;

use feature 'unicode_strings';
use feature 'fc';

use Test::More tests => 14;

use lib qw(lib ../lib t);

use Tester;
use Unicode::Normalize qw(NFD);


# Use the following values in the tests. If these ever become unsuitable, they can be
# replaced with other values here.

my $FAMILY = 'Canidae';			# a family with opinions of every type
my $GENUS = 'Canis';			# a genus
my $SENIOR = 'Stegosaurus';		# a genus with junior synonyms
my $JUNIOR = 'Hypsirophus';		# one of them
my $OP_AUTHOR = 'Tedford';		# an author of many opinions about $FAMILY
my $OP_YEARS = '1999-2005';		# a range of years with opinions about $FAMILY
my $LIST_YEAR = '1999';			# a year with many opinions in the database

# The status of the opinions selected by each value of 'op_type', except 'all' and
# 'class'.

my %OP_STATUS = ( accepted => qr{^belongs to$},
		  junior => qr{synonym of$|^replaced by$},
		  invalid => qr{^nomen |^invalid subgroup of$} );

# For each output block, a field that it adds to at least one of the opinions about
# $FAMILY in JSON output.

my %BLOCK_FIELD = ( attr => 'att', basis => 'bas', pages => 'pag', diag => 'odx',
		    seq => 'lsq', ref => 'ref', refattr => 'aut', ent => 'eni',
		    entname => 'ent', crmod => 'dcr', full => 'bas' );

# The ranks of the values of 'basis', with the highest first.

my %BASIS_RANK = ( 'stated with evidence' => 1, 'stated without evidence' => 2,
		   'implied' => 3, 'second hand' => 4 );

# For each value of the parameter 'order', a function that returns the value by which
# the opinions are ordered, whether it is compared as a number, and the default
# direction.

my %ORDER = ( name => [ sub { fold($_[0]{nam}) }, 0, 'asc' ],
	      childname => [ sub { fold($_[0]{cnm} // $_[0]{nam}) }, 0, 'asc' ],
	      ref => [ sub { ($_[0]{rid} // '') =~ /(\d+)/ ? $1 : undef }, 1, 'asc' ],
	      pubyr => [ sub { $_[0]{opy} }, 1, 'desc' ],
	      author => [ sub { fold($_[0]{oat}) }, 0, 'asc' ],
	      optype => [ sub { $_[0]{otp} }, 0, 'asc' ],
	      created => [ sub { $_[0]{dcr} }, 0, 'desc' ],
	      modified => [ sub { $_[0]{dmd} }, 0, 'desc' ],
	      basis => [ sub { -$BASIS_RANK{$_[0]{bas} // ''} }, 1, 'desc' ],
	      id => [ sub { ($_[0]{oid} // '') =~ /(\d+)/ ? $1 : undef }, 1, 'asc' ] );

# Start by creating an instance of the Tester class, with which to conduct the
# following tests.

my $T = Tester->new({ prefix => 'data1.2' });

# Make sure that the test server is using the real session data, so that the names of
# people can be looked up. A test file run earlier may have left the test session data
# enabled. A server that is not in test mode always uses the real session data, so that
# the test files can also be run against it.

my $test_mode = $T->test_mode_nocheck('session_data', 'disable');

BAIL_OUT("could not deselect test session data")
    unless $test_mode || $T->has_error_like(qr{not in test mode});


# Return the values of the specified field from a list of records.

sub field_values {
    
    my ($field, @records) = @_;
    
    return map { $_->{$field} } @records;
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


# Return the records fetched by the specified URL, allowing an empty result.

sub fetch_any {
    
    my ($url, $label) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    return $T->fetch_records($url, $label, { no_records_ok => 1 });
}


# Check the output formats. The text formats must give the same records, and the same
# values as JSON with the same vocabulary.

subtest 'formats' => sub {
    
    my $url = "taxa/opinions.%s?base_name=$GENUS&show=attr,basis,ref";
    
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
};


# Check opinions/single and opinions/list with identifiers. They must give the records
# that taxa/opinions gives.

subtest 'opinions by identifier' => sub {
    
    my @r = $T->fetch_records("/taxa/opinions.json?name=$GENUS&show=attr,ref", "taxa/opinions");
    
    return unless @r >= 2;
    
    my ($s) = $T->fetch_records("/opinions/single.json?id=$r[0]{oid}&show=attr,ref",
				"opinions/single");
    
    is_deeply( $s, $r[0], "opinions/single gives the record that taxa/opinions gives" );
    
    my @l = $T->fetch_records("/opinions/list.json?id=$r[0]{oid},$r[1]{oid}&show=attr,ref",
			      "opinions/list id");
    
    same_set_ok( [ field_values('oid', @l) ], [ $r[0]{oid}, $r[1]{oid} ],
		 "opinions/list gives the opinions with the given identifiers" );
    
    my ($l0) = grep { $_->{oid} eq $r[0]{oid} } @l;
    
    is_deeply( $l0, $r[0], "with the same values" );
    
    $T->fetch_nocheck("/opinions/single.json?id=opn:999999999", "unknown identifier");
    
    $T->ok_response_code('404', "an unknown identifier gets a 404 response");
    
    $T->fetch_nocheck("/opinions/single.json?id=foo", "bad identifier");
    
    $T->ok_response_code('400', "a bad identifier gets a 400 response");
};


# Check the parameter 'op_type'. The values divide the opinions as follows: 'all' into
# 'valid' and 'invalid', 'valid' into 'accepted' and 'junior'. 'class' gives the
# classification opinions, one for each taxon.

subtest 'op_type' => sub {
    
    my %r;
    
    foreach my $type ( qw(all class valid invalid accepted junior) )
    {
	$r{$type} = [ $T->fetch_records("/taxa/opinions.json?base_name=$FAMILY&op_type=$type",
					"op_type=$type") ];
    }
    
    my %ids = map { $_ => [ field_values('oid', @{$r{$_}}) ] } keys %r;
    
    divides_ok( $ids{valid}, $ids{invalid}, $ids{all}, "valid and invalid make up all" );
    divides_ok( $ids{accepted}, $ids{junior}, $ids{valid}, "accepted and junior make up valid" );
    subset_ok( $ids{class}, $ids{all}, "class is some of all" );
    
    foreach my $type ( sort keys %OP_STATUS )
    {
	ok( ! grep( { ($_->{sta} // '') !~ $OP_STATUS{$type} } @{$r{$type}} ),
	    "op_type=$type gives opinions of the proper status" );
    }
    
    # The classification opinions are those of type 'C', one for each taxon of
    # taxa/list.
    
    my @taxa = $T->fetch_records("/taxa/list.json?base_name=$FAMILY", "taxa/list");
    
    ok( ! grep( { $_->{otp} ne 'C' } @{$r{class}} ), "class gives opinions of type 'C'" );
    same_set_ok( [ field_values('tid', @{$r{class}}) ], [ field_values('oid', @taxa) ],
		 "there is a classification opinion for each taxon" );
    is( scalar(@{$r{class}}), scalar(@taxa), "and only one" );
    
    # By default, the opinions about each taxon start with its classification opinion.
    
    my %first;
    $first{$_->{tid}} //= $_->{otp} foreach @{$r{all}};
    
    ok( ! grep( { $_ ne 'C' } values %first ), "the classification opinion of each taxon is first" );
};


# Check the selection of taxa. The opinions must be about the taxa that taxa/list reports
# for the same parameters, and with op_type=class there must be one about each.

subtest 'taxon selection' => sub {
    
    my ($genus) = $T->fetch_records("/taxa/list.json?name=$GENUS", "genus");
    
    return unless $genus;
    
    my $id = $genus->{oid};
    
    foreach my $params ( "name=$GENUS", "base_name=$GENUS", "taxon_id=$id", "base_id=$id",
			 "match_name=$GENUS%", "name=$SENIOR&rel=synonyms",
			 "name=$JUNIOR&rel=senior", "name=$GENUS&rel=children",
			 "name=$GENUS&rel=parent", "name=$GENUS&rel=all_parents",
			 "name=$GENUS&rel=variants", "base_name=$FAMILY^$GENUS" )
    {
	my @t = $T->fetch_records("/taxa/list.json?$params", "taxa/list $params");
	my @o = $T->fetch_records("/taxa/opinions.json?$params", "opinions $params");
	my @c = $T->fetch_records("/taxa/opinions.json?$params&op_type=class",
				  "class opinions $params");
	
	my %taxa = map { $_->{oid} => $_ } @t;
	
	subset_ok( [ field_values('tid', @o) ], [ keys %taxa ],
		   "$params gives opinions about the taxa of taxa/list" );
	
	# Every taxon has a classification opinion, except the root, which has no parent.
	
	same_set_ok( [ field_values('tid', @c) ], [ grep { $taxa{$_}{par} } keys %taxa ],
		     "$params with op_type=class gives one for each" )
	    if $params !~ /variants/;
    }
    
    # With rel=all_parents, the classification ends at the base.
    
    my @p = $T->fetch_records("/taxa/opinions.json?name=$GENUS&rel=all_parents&op_type=class",
			      "classification");
    
    is( $p[-1]{nam}, $GENUS, "the classification ends at the base" ) if @p;
};


# Check the parameters that filter the taxa. The opinions must be about the taxa that
# taxa/list reports for the same parameters.

subtest 'taxon filters' => sub {
    
    foreach my $filter ( 'taxon_status=junior', 'taxon_status=invalid', 'rank=genus',
			 'extant=yes', 'max_ma=20', 'interval=Miocene', 'depth=1',
			 'taxa_created_before=2010',
			 # [Added by Claude under the guidance of Michael McClennen]
			 'taxon_author=Merriam', 'taxon_pubyr=1800-1899' )
    {
	my @t = $T->fetch_records("/taxa/list.json?base_name=$FAMILY&$filter", "taxa/list $filter");
	my @c = $T->fetch_records("/taxa/opinions.json?base_name=$FAMILY&$filter&op_type=class",
				  "opinions $filter");
	
	same_set_ok( [ field_values('tid', @c) ], [ field_values('oid', @t) ],
		     "$filter gives the class opinions of the taxa of taxa/list" );
    }
};


# Check the parameters that filter the opinions by author and year, by reference, and by
# publication.

subtest 'opinion filters' => sub {
    
    my @all = $T->fetch_records("/taxa/opinions.json?base_name=$FAMILY&show=ref", "all");
    
    return unless @all;
    
    my @a = $T->fetch_records("/taxa/opinions.json?base_name=$FAMILY&op_author=$OP_AUTHOR",
			      "op_author");
    my @y = $T->fetch_records("/taxa/opinions.json?base_name=$FAMILY&op_pubyr=$OP_YEARS",
			      "op_pubyr");
    my @r = $T->fetch_records("/taxa/opinions.json?base_name=$FAMILY&ref_author=$OP_AUTHOR" .
			      "&show=ref", "ref_author");
    
    my ($from, $to) = split /-/, $OP_YEARS;
    
    cmp_ok( scalar(@a), '>', 0, "op_author found opinions" );
    ok( ! grep( { $_->{oat} !~ /$OP_AUTHOR/ } @a ), "by that author" );
    cmp_ok( scalar(@y), '>', 0, "op_pubyr found opinions" );
    ok( ! grep( { $_->{opy} < $from || $_->{opy} > $to } @y ), "from those years" );
    same_set_ok( [ field_values('oid', @r) ],
		 [ field_values('oid', grep { ($_->{ref} // '') =~ /$OP_AUTHOR/ } @all) ],
		 "ref_author gives the opinions from references by that author" );
    
    # 'published' divides the opinions of opinions/list.
    
    my @l = $T->fetch_records("/opinions/list.json?op_pubyr=$LIST_YEAR", "opinions/list");
    my @yes = fetch_any("/opinions/list.json?op_pubyr=$LIST_YEAR&published=yes", "published=yes");
    my @no = fetch_any("/opinions/list.json?op_pubyr=$LIST_YEAR&published=no", "published=no");
    
    divides_ok( [ field_values('oid', @yes) ], [ field_values('oid', @no) ],
		[ field_values('oid', @l) ], "published=yes and published=no make up all" );
    
    # opinions/list gives the opinions of taxa/opinions with the same filters.
    
    my @la = $T->fetch_records("/opinions/list.json?op_author=$OP_AUTHOR", "opinions/list op_author");
    
    subset_ok( [ field_values('oid', @a) ], [ field_values('oid', @la) ],
	       "opinions/list op_author includes those of taxa/opinions" );
};


# Check the parameters that select opinions by the dates and the people who created and
# modified them.

subtest 'dates and people' => sub {
    
    my @all = $T->fetch_records("/taxa/opinions.json?base_name=$FAMILY&show=ent", "all");
    
    return unless @all;
    
    my @ids = field_values('oid', @all);
    
    foreach my $f ( [ 'ops_created_before=2010', 'ops_created_after=2010' ],
		    [ 'ops_modified_before=2015', 'ops_modified_after=2015' ] )
    {
	my ($before, $after) = @$f;
	
	my @b = fetch_any("/taxa/opinions.json?base_name=$FAMILY&$before", $before);
	my @a = fetch_any("/taxa/opinions.json?base_name=$FAMILY&$after", $after);
	
	divides_ok( [ field_values('oid', @b) ], [ field_values('oid', @a) ], \@ids,
		    "$before and $after make up all" );
    }
    
    # Use the person who authorized the most of these opinions.
    
    my %count;
    $count{$_->{ati}}++ foreach grep { $_->{ati} } @all;
    my ($person) = sort { $count{$b} <=> $count{$a} } keys %count;
    
    ok( $person, "found a person who authorized some of the opinions" ) || return;
    
    my %r;
    
    foreach my $param ( qw(authorized entered modified touched authent) )
    {
	$r{$param} = [ field_values('oid',
				    fetch_any("/taxa/opinions.json?base_name=$FAMILY" .
					      "&ops_${param}_by=$person", "ops_${param}_by")) ];
    }
    
    my @not = fetch_any("/taxa/opinions.json?base_name=$FAMILY&ops_authorized_by=!$person",
			"negated");
    
    same_set_ok( $r{authorized}, [ field_values('oid', grep { $_->{ati} eq $person } @all) ],
		 "ops_authorized_by gives the opinions authorized by that person" );
    same_set_ok( $r{entered}, [ field_values('oid', grep { $_->{eni} eq $person } @all) ],
		 "ops_entered_by gives the opinions entered by that person" );
    same_set_ok( $r{modified}, [ field_values('oid', grep { ($_->{mdi} // '') eq $person } @all) ],
		 "ops_modified_by gives the opinions modified by that person" );
    same_set_ok( $r{touched}, [ @{$r{authorized}}, @{$r{entered}}, @{$r{modified}} ],
		 "ops_touched_by gives the opinions of all three" );
    same_set_ok( $r{authent}, [ @{$r{authorized}}, @{$r{entered}} ],
		 "ops_authent_by gives those authorized or entered by that person" );
    divides_ok( $r{authorized}, [ field_values('oid', @not) ], \@ids,
		"ops_authorized_by and its negation make up all" );
};


# Check the output blocks. With each block, the same opinions must be returned, and the
# block must add its fields.

subtest 'output blocks' => sub {
    
    my @base = $T->fetch_records("/taxa/opinions.json?base_name=$FAMILY", "base");
    
    return unless @base;
    
    my @ids = field_values('oid', @base);
    
    foreach my $block ( sort keys %BLOCK_FIELD )
    {
	my $field = $BLOCK_FIELD{$block};
	
	my @r = $T->fetch_records("/taxa/opinions.json?base_name=$FAMILY&show=$block",
				  "show=$block");
	
	same_set_ok( [ field_values('oid', @r) ], \@ids, "show=$block gives the same opinions" );
	ok( grep( { defined $_->{$field} && $_->{$field} ne '' } @r ),
	    "show=$block adds the field '$field'" );
    }
    
    # [Added by Claude under the guidance of Michael McClennen: 'show=full' includes the
    # basis, and gives no warning. It warned of the undefined block '1.2:opinions:basis'.]
    
    my @f = $T->fetch_records("/taxa/opinions.json?base_name=$FAMILY&show=full", "show=full");
    my @w = $T->get_warnings;
    
    ok( ! @w, "show=full gives no warnings" ) || diag("    $w[0]");
    ok( grep( { defined $_->{bas} && $_->{bas} ne '' } @f ), "show=full adds the field 'bas'" );
};


# Check the parameter 'order'. Each value must order the opinions by the corresponding
# field, in the default direction and with '.asc' and '.desc'.

subtest 'order' => sub {
    
    foreach my $order ( sort keys %ORDER )
    {
	my ($key, $numeric, $default) = @{$ORDER{$order}};
	
	foreach my $suffix ( '', '.asc', '.desc' )
	{
	    my $dir = $suffix ? substr($suffix, 1) : $default;
	    
	    my @r = $T->fetch_records("/taxa/opinions.json?base_name=$FAMILY&order=$order$suffix" .
				      "&show=basis,crmod", "order=$order$suffix");
	    
	    my @values = grep { defined } map { $key->($_) } @r;
	    
	    my @wrong = grep {
		my $c = $numeric ? $values[$_] - $values[$_-1] : $values[$_] cmp $values[$_-1];
		$dir eq 'asc' ? $c < 0 : $c > 0 } 1..$#values;
	    
	    ok( @values > 1 && ! @wrong, "order=$order$suffix gives the opinions in $dir order" ) ||
		diag("    out of order at position " . ($wrong[0] // '?'));
	}
    }
};


# Check opinions/list with all_records, and the special parameters limit, offset, and
# rowcount. By default, the opinions are ordered by identifier.

subtest 'opinions/list' => sub {
    
    my @r = $T->fetch_records("/opinions/list.json?all_records&limit=20&rowcount", "all_records");
    
    is( scalar(@r), 20, "limit=20 gives 20 opinions" );
    cmp_ok( $T->get_meta('last', 'records_found'), '>', 100000, "rowcount reports the number" );
    
    my @o = $T->fetch_records("/opinions/list.json?all_records&limit=10&offset=10", "offset");
    
    is_deeply( [ field_values('oid', @o) ], [ field_values('oid', @r[10..19]) ],
	       "offset skips the first opinions" );
    
    my @c = $T->fetch_records("/opinions/list.json?op_author=$OP_AUTHOR&op_type=class",
			      "op_type=class");
    
    ok( @c && ! grep( { $_->{otp} ne 'C' } @c ), "op_type=class gives classification opinions" );
    
    my @a = $T->fetch_records("/opinions/list.json?op_author=$OP_AUTHOR", "default order");
    my @ids = map { /(\d+)/ ? $1 : 0 } field_values('oid', @a);
    
    ok( @ids > 1 && ! grep( { $ids[$_] < $ids[$_-1] } 1..$#ids ),
	"by default, the opinions are ordered by identifier" );
};


# Check that 'limit=0' with 'rowcount' returns no records and the same count as a request
# without the limit. Both operations got a 500 response, because the statement that the
# records were to be read from was left unfinished. [Added by Claude under the guidance
# of Michael McClennen]

subtest 'limit=0' => sub {
    
    foreach my $url ( "/taxa/opinions.json?base_name=$FAMILY",
		      "/opinions/list.json?op_author=$OP_AUTHOR" )
    {
	my @all = $T->fetch_records($url, "$url");
	
	my @r = $T->fetch_records("$url&limit=0&rowcount", "$url&limit=0",
				  { no_records_ok => 1 });
	
	is( scalar(@r), 0, "$url&limit=0 returns no records" );
	is( $T->get_meta('last', 'records_found'), scalar(@all),
	    "$url&limit=0&rowcount reports the number of records" );
    }
};


# Check the parameter 'ref_id' of opinions/list, which selects the opinions entered from
# the specified references. It was not accepted. [Added by Claude under the guidance of
# Michael McClennen]

subtest 'opinions/list ref_id' => sub {
    
    my @a = $T->fetch_records("/opinions/list.json?op_author=$OP_AUTHOR", "opinions by author");
    my %seen;
    my @refs = grep { ! $seen{$_}++ } field_values('rid', @a);
    
    ok( @refs >= 2, "the opinions by the author come from at least two references" ) || return;
    
    my $two = "$refs[0],$refs[1]";
    my @r = $T->fetch_records("/opinions/list.json?ref_id=$two", "ref_id");
    
    ok( @r && ! grep( { $_->{rid} ne $refs[0] && $_->{rid} ne $refs[1] } @r ),
	"ref_id selects opinions from the references" );
    
    my $count = 0;
    
    foreach my $ref ( @refs[0..1] )
    {
	my ($c) = $T->fetch_records("/refs/single.json?id=$ref&show=counts", "refs/single $ref");
	$count += $c->{rcp} // 0;
    }
    
    is( scalar(@r), $count, "all of them, as counted by refs/single" );
    
    my @assoc = $T->fetch_records("/combined/associated.json?ref_id=$two&type=opn", "combined/associated");
    
    is_deeply( [ sort { $a cmp $b } field_values('oid', @r) ],
	       [ sort { $a cmp $b } field_values('oid', @assoc) ],
	       "the same opinions as combined/associated" );
    
    my @num = $T->fetch_records("/opinions/list.json?ref_id=" . join(',', map { /(\d+)/ } @refs[0..1]),
				"ref_id by number");
    
    is_deeply( [ field_values('oid', @num) ], [ field_values('oid', @r) ], "numbers give the same" );
    
    my @c = $T->fetch_records("/opinions/list.json?ref_id=$two&op_type=class", "op_type=class");
    
    ok( @c && @c <= @r && ! grep( { $_->{otp} ne 'C' } @c ), "op_type=class selects among them" );
    
    my @f = fetch_any("/opinions/list.json?ref_id=$two&op_author=$OP_AUTHOR", "with op_author");
    my %by_author = map { $_ => 1 } field_values('oid', @a);
    
    ok( @f && ! grep( { ! $by_author{$_} } field_values('oid', @f) ), "ref_id combines with op_author" );
    
    my @bad = fetch_any("/opinions/list.json?ref_id=foo", "bad ref_id");
    
    is( scalar(@bad), 0, "a bad value selects nothing" );
    $T->ok_warning_like(qr{ref_id}, "with a warning");
};


# Check that bad parameters get the proper responses.

subtest 'bad parameters' => sub {
    
    my @cases = ( [ "taxa/opinions.json?base_name=$FAMILY&foo=bar", qr{parameter 'foo'}i,
		    "unknown parameter" ],
		  [ "taxa/opinions.json?op_type=class", qr{must specify}i, "no selector" ],
		  [ "taxa/opinions.json?base_name=$FAMILY&op_type=foo", qr{op_type}i,
		    "bad op_type" ],
		  [ "taxa/opinions.json?base_name=$FAMILY&order=foo", qr{order}i, "bad order" ],
		  [ "opinions/list.json?op_type=class", qr{must specify|at least one}i,
		    "opinions/list without a selector" ] );
    
    foreach my $c ( @cases )
    {
	my ($url, $error, $label) = @$c;
	
	$T->fetch_nocheck("/$url", $label);
	
	$T->ok_response_code('400', "$label gets a 400 response");
	$T->ok_error_like($error, "$label gets the proper error");
    }
};
