# -*- mode: cperl -*-
#
# PBDB 1.2
# --------
#
# The purpose of this file is to test the operations /data1.2/taxa/refs and
# /data1.2/taxa/byref, which list the bibliographic references associated with a set of
# taxa. The references associated with occurrences and specimens (occs/refs,
# occs/taxabyref, specs/refs) are computed by the same code, so some of them are
# tested here too.
#
# Added by Claude under the guidance of Michael McClennen, to replace pb2-12-taxa-refs.t.
#
# These tests run against the live data, so they check that the results are consistent
# with each other and with other operations rather than checking exact counts. Each
# subtest fetches everything it needs, and does not depend on the others.

use strict;

use feature 'unicode_strings';
use feature 'fc';

use Test::More tests => 27;

use lib qw(lib ../lib t);

use Tester;
use Unicode::Normalize qw(NFD);


# Use the following taxa in the tests. If these ever become unsuitable, they can be
# replaced with other values here.

my $SINGLE_TAXON = 'Felis';		# a genus with a single authority reference
my $SUBTREE_1 = 'Canidae';		# a family with references of every type
my $SUBTREE_2 = 'Felidae';		# a family with extinct genera and junior synonyms
my $LARGE_TAXON = 'Mollusca';		# a taxon with more than a million occurrences
my $MATCH_NAME = 'CANIS %';		# a pattern matching the species of a genus
my $SYNONYMS = 'Stegosaurus';		# a genus with junior synonyms
my $VARIANTS = 'Ranella bufo';		# a species with many name variants
my $EXCLUSION = 'Dinosauria^Aves';	# a subtree with a subtree excluded
my $EXCLUDED = 'Aves';			# the excluded subtree
my $INTERVAL = 'Paleogene';		# an interval in which part of that subtree occurs
my $IMMEDIATE = 'Hypsirophus';		# a genus that is a junior synonym of another
my $COMMON_NAME = 'whale';		# the common name of a taxon, in English
my $COMMON_TAXON = 'Cetacea';		# that taxon
my $REF_WORD = 'carnivora';		# a word in many titles of references of $SUBTREE_1
my $PUB_WORD = 'quaternary';		# a word in many titles of their publications

# The values of the field 'rtp' (ref_type) in JSON output, for each value of the
# parameter 'ref_type'. Each reference returned must have only these codes.

my %RTP_CODES = ( auth => 'A', var => 'A,V', class => 'C', ops => 'C,U',
		  taxonomy => 'A,C', occs => 'O', specs => 'S', colls => 'P' );

# Start by creating an instance of the Tester class, with which to conduct the
# following tests.

my $T = Tester->new({ prefix => 'data1.2' });

# Make sure that the test server is using the real session data, so that names of people
# can be looked up. A test file run earlier may have left the test session data enabled.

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


# Return a string with case, accents, and trailing spaces removed, so that values can be
# compared the way the database collation compares them.

sub fold {
    
    my $s = NFD(shift // '');
    $s =~ s/\pM//g;
    $s =~ s/\s+$//;
    
    return fc $s;
}


# Check that two lists contain the same values in the same order. If not, report the first
# position at which they differ.

sub same_list_ok {
    
    my ($list1, $list2, $message) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    my $last = @$list1 > @$list2 ? $#$list1 : $#$list2;
    my ($i) = grep { ($list1->[$_] // '') ne ($list2->[$_] // '') } 0..$last;
    
    ok( ! defined $i, $message ) ||
	diag("    they differ at position $i: '" . ($list1->[$i] // '') . "' and '" .
	     ($list2->[$i] // '') . "'");
}


# Check the references of a single taxon, and the handling of a bad name.

subtest 'single taxon' => sub {
    
    # The authority reference of a taxon must be the reference given by taxa/single.
    
    my ($t1) = $T->fetch_records("/taxa/single.json?name=$SINGLE_TAXON", "taxa/single");
    
    ok( $t1 && $t1->{rid} =~ /^ref:\d+$/, "taxa/single gives the authority reference" ) ||
	return;
    
    my @r1 = $T->fetch_records("/taxa/refs.json?name=$SINGLE_TAXON&ref_type=auth",
			       "authority reference");
    
    is( scalar(@r1), 1, "found one authority reference" );
    is( $r1[0]{oid}, $t1->{rid}, "it is the reference given by taxa/single" );
    is( $r1[0]{rtp}, 'A', "its type is 'A'" );
    
    # A name with invalid characters gets a warning and no records, or a 400 response
    # with 'strict'.
    
    $T->fetch_nocheck("/taxa/refs.json?name=abc*", "invalid name");
    
    $T->ok_response_code('200', "invalid name gets a 200 response");
    $T->ok_warning_like(qr{invalid characters}, "invalid name gets a warning");
    $T->ok_no_records("invalid name returns no records");
    
    $T->fetch_nocheck("/taxa/refs.json?name=abc*&strict", "invalid name with strict");
    
    $T->ok_response_code('400', "invalid name with 'strict' gets a 400 response");
    $T->ok_error_like(qr{invalid characters}, "invalid name with 'strict' gets an error");
};


# Check the parameter 'match_name', which selects taxa whose names match a pattern.

subtest 'name matching' => sub {
    
    my @r = $T->fetch_records("/taxa/refs.json?match_name=$MATCH_NAME&ref_type=auth",
			      "match_name refs");
    my @b = $T->fetch_records("/taxa/byref.json?match_name=$MATCH_NAME&ref_type=auth",
			      "match_name byref");
    my @t = $T->fetch_records("/taxa/list.json?match_name=$MATCH_NAME", "match_name taxa");
    
    return unless @r && @b && @t;
    
    # The references are the authorities of the matching taxa, and byref lists those
    # taxa under them.
    
    same_set_ok( [ field_values('oid', @r) ], [ field_values('rid', @t) ],
		 "the references are the authorities of the matching taxa" );
    same_set_ok( [ field_values('rid', @b) ], [ field_values('oid', @r) ],
		 "byref lists the same references" );
    same_set_ok( [ field_values('tid', @b) ], [ field_values('oid', @t) ],
		 "byref lists the matching taxa" );
    
    # A pattern with invalid characters gets a warning, or a 400 response with 'strict'.
    
    $T->fetch_nocheck("/taxa/refs.json?match_name=abc*", "invalid pattern");
    
    $T->ok_response_code('200', "invalid pattern gets a 200 response");
    $T->ok_warning_like(qr{invalid characters}, "invalid pattern gets a warning");
    
    $T->fetch_nocheck("/taxa/refs.json?match_name=abc*&strict", "invalid pattern with strict");
    
    $T->ok_response_code('400', "invalid pattern with 'strict' gets a 400 response");
};


# Check that the JSON, text, and RIS formats return the same references in the same
# order.

subtest 'formats' => sub {
    
    my @rj = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1", "json");
    my @rt = $T->fetch_records("/taxa/refs.txt?base_name=$SUBTREE_1", "txt");
    my @rr = $T->fetch_records("/taxa/refs.ris?base_name=$SUBTREE_1", "ris");
    
    cmp_ok( scalar(@rj), '>', 100, "json found more than 100 references" ) || return;
    
    is_deeply( [ field_values('oid', @rj) ],
	       [ map { "ref:$_" } field_values('reference_no', @rt) ],
	       "txt returns the same references in the same order" );
    
    is_deeply( [ field_values('oid', @rj) ], [ field_values('ID', @rr) ],
	       "ris returns the same references in the same order" );
    
    my @bad = grep { $_->{oid} !~ /^ref:\d+$/ || ! $_->{al1} || $_->{pby} !~ /^\d{4}/ } @rj;
    
    ok( ! @bad, "every json record has an identifier, a first author, and a year" ) ||
	diag("    for example '$bad[0]{oid}'");
};


# Check the parameter 'ref_type'.

subtest 'reference types' => sub {
    
    my @all = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&ref_type=all",
				"ref_type=all");
    
    return unless @all;
    
    my @all_ids = field_values('oid', @all);
    
    # The default is 'all'.
    
    my @default = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1", "default");
    
    same_set_ok( [ field_values('oid', @default) ], \@all_ids,
		 "the default is ref_type=all" );
    
    # Each type returns references with only the expected codes, all of which are among
    # those returned for 'all'.
    
    my %ids;
    
    foreach my $type ( qw(auth var class ops taxonomy occs specs colls) )
    {
	my @r = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&ref_type=$type",
				  "ref_type=$type");
	
	$ids{$type} = [ field_values('oid', @r) ];
	
	my %allowed = map { $_ => 1 } split /,/, $RTP_CODES{$type};
	my @bad = grep { grep { ! $allowed{$_} } split /,/, $_->{rtp} } @r;
	
	ok( ! @bad, "ref_type=$type returns only types '$RTP_CODES{$type}'" ) ||
	    diag("    for example '$bad[0]{oid}' with '$bad[0]{rtp}'");
	
	subset_ok( $ids{$type}, \@all_ids, "ref_type=$type is a subset of ref_type=all" );
    }
    
    # Together, the separate types make up 'all', and 'taxonomy' is 'auth' plus 'class'.
    
    same_set_ok( [ map { @{$ids{$_}} } qw(auth var ops occs specs colls) ], \@all_ids,
		 "the separate types together make up ref_type=all" );
    
    same_set_ok( [ @{$ids{auth}}, @{$ids{class}} ], $ids{taxonomy},
		 "ref_type=taxonomy is auth plus class" );
    
    # A list of types is the union of those types.
    
    my @list = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&ref_type=auth,occs",
				 "ref_type=auth,occs");
    
    same_set_ok( [ field_values('oid', @list) ], [ @{$ids{auth}}, @{$ids{occs}} ],
		 "ref_type=auth,occs is the union of auth and occs" );
    
    # A bad value gets a 400 response, unless there is also a good value.
    
    $T->fetch_nocheck("/taxa/refs.json?base_name=$SUBTREE_1&ref_type=foo", "bad ref_type");
    
    $T->ok_response_code('400', "bad ref_type gets a 400 response");
    $T->ok_error_like(qr{No valid reference type}, "bad ref_type gets an error");
    
    $T->fetch_nocheck("/taxa/refs.json?base_name=$SUBTREE_1&ref_type=class,foo",
		      "good and bad ref_type");
    
    $T->ok_response_code('200', "good and bad ref_type gets a 200 response");
    $T->ok_warning_like(qr{bad value 'foo' for 'ref_type'}, "bad value gets a warning");
};


# Check the output block 'counts', which reports the number of taxa, opinions,
# occurrences, and collections entered from each reference over the whole database. The
# counts must be the same as those given by refs/single.

subtest 'counts' => sub {
    
    my @r = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&show=counts",
			      "show=counts");
    
    return unless @r;
    
    my @counts = qw(rct rcp rcl rco rcc);
    my @missing = grep { my $r = $_; grep { ! defined $r->{$_} } @counts } @r;
    
    ok( ! @missing, "every record has the counts " . join(', ', @counts) ) ||
	diag("    for example '$missing[0]{oid}'");
    
    my @nonzero = grep { $_->{rct} || $_->{rco} } @r;
    
    cmp_ok( scalar(@nonzero), '>', 10, "more than ten references have nonzero counts" );
    
    foreach my $r ( @r[0..4] )
    {
	my ($id) = $r->{oid} =~ /(\d+)/;
	my ($s) = $T->fetch_records("/refs/single.json?id=$id&show=counts", "refs/single");
	
	is_deeply( { map { $_ => $r->{$_} } @counts }, { map { $_ => $s->{$_} } @counts },
		   "counts for '$r->{oid}' are the same as from refs/single" );
    }
    
    # The counts are also reported in the text format.
    
    my ($t) = $T->fetch_records("/taxa/refs.txt?base_name=$SUBTREE_1&show=counts&limit=1",
				"show=counts txt");
    
    is( $t->{n_taxa}, $r[0]{rct}, "txt reports n_taxa" );
    is( $t->{n_occs}, $r[0]{rco}, "txt reports n_occs" );
};


# Check the output blocks that add fields to the references, or change them.

subtest 'output blocks' => sub {
    
    my @base = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1", "base");
    
    return unless @base;
    
    # 'formatted' replaces the separate fields with a formatted reference, and 'both'
    # gives both.
    
    my @rf = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&show=formatted",
			       "show=formatted");
    my @rb = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&show=both",
			       "show=both");
    
    same_list_ok( [ field_values('oid', @rf) ], [ field_values('oid', @base) ],
		  "show=formatted returns the same references in the same order" );
    ok( ! grep( { ! $_->{ref} || defined $_->{tit} } @rf ),
	"show=formatted gives 'ref' instead of 'tit'" );
    ok( ! grep( { ! $_->{ref} } @rb ), "show=both gives 'ref'" );
    same_list_ok( [ field_values('tit', @rb) ], [ field_values('tit', @base) ],
		  "show=both gives the same titles as without it" );
    
    # 'attr' adds the attribution, and 'comments' the comments of the references that
    # have them.
    
    my @ra = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&show=attr",
			       "show=attr");
    my @rc = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&show=comments",
			       "show=comments");
    my @rr = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&show=relevance",
			       "show=relevance");
    
    ok( ! grep( { ! $_->{atr} } @ra ), "show=attr gives 'atr' for every reference" );
    is( scalar(@rc), scalar(@base), "show=comments returns the same number of references" );
    ok( grep( { $_->{rem} } @rc ), "show=comments gives 'rem' for some references" );
    is( scalar(@rr), scalar(@base), "show=relevance returns the same number of references" );
    
    # 'collcounts' gives the number of occurrences and specimens entered from each
    # reference in the collection given by 'count_id', which must be the same as from
    # refs/single. Use a collection with specimens.
    
    my ($spec) = grep { $_->{cid} }
	$T->fetch_records("/specs/list.json?base_name=$SUBTREE_1&show=coll&limit=100",
			  "specimens");
    my $coll_id = $spec ? $spec->{cid} : 'col:1';
    
    my @rn = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1" .
			       "&show=collcounts&count_id=$coll_id", "show=collcounts");
    my @counted = grep { $_->{rcco} || $_->{rccs} } @rn;
    
    ok( grep( { $_->{rcco} } @counted ), "show=collcounts gives 'rcco' for some references" );
    ok( grep( { $_->{rccs} } @counted ), "show=collcounts gives 'rccs' for some references" );
    
    foreach my $r ( grep { $_ } @counted[0..4] )
    {
	my ($id) = $r->{oid} =~ /(\d+)/;
	my ($s) = $T->fetch_records("/refs/single.json?id=$id&show=collcounts" .
				    "&count_id=$coll_id", "refs/single");
	
	is_deeply( [ $r->{rcco}, $r->{rccs} ], [ $s->{rcco}, $s->{rccs} ],
		   "collcounts for '$r->{oid}' are the same as from refs/single" );
    }
    
    $T->fetch_nocheck("/taxa/refs.json?base_name=$SUBTREE_1&show=collcounts",
		      "show=collcounts without count_id");
    
    $T->ok_response_code('400', "show=collcounts without count_id gets a 400 response");
    
    # 'none' suppresses the records, but the count is still reported.
    
    $T->fetch_nocheck("/taxa/refs.json?base_name=$SUBTREE_1&show=none&rowcount", "show=none");
    
    $T->ok_no_records("show=none returns no records");
    is( $T->get_meta('last', 'records_found'), scalar(@base), "show=none reports the count" );
    
    # 'authorlist' gives a list of authors for every reference, the same as refs/single
    # gives, and 'edit' includes it. These run a query for each reference, which needs
    # the main query to have been read all at once.
    
    my @rl = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&show=authorlist",
			       "show=authorlist");
    my @re = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&show=edit",
			       "show=edit");
    
    same_list_ok( [ field_values('oid', @rl) ], [ field_values('oid', @base) ],
		  "show=authorlist returns the same references in the same order" );
    ok( @rl && ! grep( { ref $_->{aut} ne 'ARRAY' || ! @{$_->{aut}} } @rl ),
	"show=authorlist gives a list of authors for every reference" );
    
    foreach my $r ( @rl[0..2] )
    {
	my ($id) = $r->{oid} =~ /(\d+)/;
	my ($s) = $T->fetch_records("/refs/single.json?id=$id&show=authorlist", "refs/single");
	
	is_deeply( $r->{aut}, $s->{aut}, "the authors of '$r->{oid}' are those from refs/single" );
    }
    
    same_list_ok( [ field_values('oid', @re) ], [ field_values('oid', @base) ],
		  "show=edit returns the same references in the same order" );
    ok( @re && ! grep( { ref $_->{aut} ne 'ARRAY' || ! $_->{dcr} } @re ),
	"show=edit gives the authors and the dates of every reference" );
};


# Check the parameter 'order'. Each value is checked by the field it sorts on: '.asc' and
# '.desc' must give the same sequence of values in opposite directions, and the default
# direction must be the documented one.

subtest 'reference order' => sub {
    
    my %FIELD = ( author => 'al1', pubyr => 'pby', reftitle => 'tit', pubtitle => 'pbt',
		  created => 'dcr', modified => 'dmd' );
    
    my %DEFAULT = ( author => 'asc', reftitle => 'asc', pubtitle => 'asc',
		    created => 'desc', modified => 'desc' );
    
    my $prefix = "/taxa/refs.json?base_name=$SUBTREE_1&show=crmod";
    
    # Return the nonempty values of a field from a list of records.
    
    my $values = sub {
	my $field = shift;
	return map { fold($_) } grep { defined $_ && $_ ne '' } field_values($field, @_);
    };
    
    foreach my $order ( sort keys %FIELD )
    {
	my $field = $FIELD{$order};
	
	my @ra = $T->fetch_records("$prefix&order=$order.asc", "order=$order.asc");
	my @rd = $T->fetch_records("$prefix&order=$order.desc", "order=$order.desc");
	
	my @asc = $values->($field, @ra);
	my @desc = $values->($field, @rd);
	
	cmp_ok( scalar(@asc), '>', 100, "order=$order.asc: found values of '$field'" ) || next;
	same_list_ok( [ reverse @desc ], \@asc,
		      "order=$order.desc is the reverse of order=$order.asc" );
	
	# Years and dates can also be compared directly.
	
	if ( $order =~ /^(pubyr|created|modified)$/ )
	{
	    my @bad = grep { $asc[$_] lt $asc[$_-1] } 1..$#asc;
	    
	    ok( ! @bad, "order=$order.asc puts '$field' in ascending order" ) ||
		diag("    for example '$asc[$bad[0]-1]' before '$asc[$bad[0]]'");
	}
	
	if ( my $dir = $DEFAULT{$order} )
	{
	    my @r = $T->fetch_records("$prefix&order=$order", "order=$order");
	    
	    same_list_ok( [ $values->($field, @r) ], $dir eq 'asc' ? \@asc : \@desc,
			  "order=$order is order=$order.$dir" );
	}
    }
    
    # 'pubtype' lists the references of each type together, in the order in which the
    # types are defined.
    
    my @ta = $T->fetch_records("$prefix&order=pubtype.asc", "order=pubtype.asc");
    my @td = $T->fetch_records("$prefix&order=pubtype.desc", "order=pubtype.desc");
    
    my $runs = sub {
	my @runs;
	foreach my $type ( map { $_->{pty} // '' } @_ )
	{
	    push @runs, $type unless @runs && $runs[-1] eq $type;
	}
	return @runs;
    };
    
    my @runs = $runs->(@ta);
    my %count;
    my @split = grep { $count{$_}++ } @runs;
    
    cmp_ok( scalar(@runs), '>', 5, "order=pubtype.asc: found more than five types" );
    ok( ! @split, "order=pubtype.asc lists the references of each type together" ) ||
	diag("    for example '$split[0]'");
    same_list_ok( [ reverse $runs->(@td) ], \@runs,
		  "order=pubtype.desc lists the types in the reverse order" );
    
    # 'rank' orders the references by the number of records associated with each one,
    # highest first unless '.asc' is added. For occurrence references, these are the
    # occurrences that occs/list reports.
    
    my @occs = $T->fetch_records("/occs/list.json?base_name=$SUBTREE_1", "occurrences");
    my %n_occs;
    $n_occs{$_->{rid}}++ foreach @occs;
    
    foreach my $order ( 'rank', 'rank.asc' )
    {
	my @r = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&ref_type=occs" .
				  "&order=$order", "order=$order");
	my @n = map { $n_occs{$_->{oid}} // 0 } @r;
	my @bad = grep { $order eq 'rank' ? $n[$_] > $n[$_-1] : $n[$_] < $n[$_-1] } 1..$#n;
	
	cmp_ok( $n[0], $order eq 'rank' ? '>' : '<', $n[-1],
		"order=$order: the counts are not all the same" ) if @n;
	ok( ! @bad, "order=$order lists the references by number of occurrences" ) ||
	    diag("    for example $n[$bad[0]-1] before $n[$bad[0]]");
	ok( ! $T->has_warning_like(qr{unrecognized order option}), "order=$order is recognized" );
    }
    
    # A bad value gets a 400 response.
    
    $T->fetch_nocheck("$prefix&order=foo", "bad order");
    
    $T->ok_response_code('400', "bad order gets a 400 response");
};


# Check the parameters that select references by their own attributes.

subtest 'reference filters' => sub {
    
    my @base = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1", "base");
    
    return unless @base;
    
    my @base_ids = field_values('oid', @base);
    
    # ref_id selects exactly the given references.
    
    my @some = @base_ids[0, 5, 10];
    my $id_list = join(',', @some);
    
    my @r1 = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&ref_id=$id_list",
			       "ref_id");
    
    same_set_ok( [ field_values('oid', @r1) ], \@some, "ref_id selects the given references" );
    
    # ref_pubyr divides the references by year.
    
    my @r2a = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&ref_pubyr=2000-",
				"ref_pubyr=2000-");
    my @r2b = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&ref_pubyr=-1999",
				"ref_pubyr=-1999");
    
    ok( ! grep( { $_->{pby} < 2000 } @r2a ), "ref_pubyr=2000- has no year before 2000" );
    ok( ! grep( { $_->{pby} > 1999 } @r2b ), "ref_pubyr=-1999 has no year after 1999" );
    same_set_ok( [ field_values('oid', @r2a, @r2b) ], \@base_ids,
		 "ref_pubyr=2000- and ref_pubyr=-1999 together make up the base" );
    
    # ref_title matches the title regardless of case.
    
    my @r3 = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&ref_title=%pliocene%",
			       "ref_title");
    
    cmp_ok( scalar(@r3), '>', 0, "ref_title found references" );
    ok( ! grep( { $_->{tit} !~ /pliocene/i } @r3 ), "every title contains 'pliocene'" );
    
    # ref_doi takes a list of DOIs separated by whitespace, since a DOI may contain a
    # comma.
    
    my @with_doi = grep { $_->{doi} } @base;
    
    if ( cmp_ok( scalar(@with_doi), '>=', 2, "found two references with DOIs" ) )
    {
	my @dois = map { $_->{doi} } @with_doi[0, 1];
	my $doi_list = join('%20', @dois);
	
	my @r4 = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&ref_doi=$doi_list",
				   "ref_doi");
	
	same_set_ok( [ field_values('oid', @r4) ], [ field_values('oid', @with_doi[0, 1]) ],
		     "ref_doi selects the references with the given DOIs" );
    }
    
    # ref_primary matches the first author, and ref_author any author.
    
    my %count;
    $count{$_->{al1}}++ foreach @base;
    my ($author) = sort { $count{$b} <=> $count{$a} } keys %count;
    
    my @r5a = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&ref_primary=$author",
				"ref_primary");
    my @r5b = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&ref_author=$author",
				"ref_author");
    
    is( scalar(@r5a), $count{$author}, "ref_primary found every reference by '$author'" );
    ok( ! grep( { $_->{al1} ne $author } @r5a ), "ref_primary found only '$author'" );
    subset_ok( [ field_values('oid', @r5a) ], [ field_values('oid', @r5b) ],
	       "ref_author found every reference that ref_primary found" );
    
    # refs_created_before and refs_created_after divide the references by date.
    
    my @r6a = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&refs_created_before=2010",
				"refs_created_before");
    my @r6b = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&refs_created_after=2010",
				"refs_created_after");
    
    same_set_ok( [ field_values('oid', @r6a, @r6b) ], \@base_ids,
		 "refs_created_before and refs_created_after together make up the base" );
    is( scalar(@r6a) + scalar(@r6b), scalar(@base), "and they do not overlap" );

    # A leading '!' selects the references that do not match, including those in which
    # the field is empty, so that a value and its negation divide the references.
    # [Added by Claude under the guidance of Michael McClennen]

    # [Changed by Claude under the guidance of Michael McClennen: the abbreviation is
    # 'CSIC', which is in parentheses in some publication titles. 'B' matched only while
    # an abbreviation could be part of any word between parentheses.]
    
    foreach my $f ( [ 'ref_title', 'fauna' ], [ 'pub_title', 'Journal' ],
		    [ 'ref_abbr', 'Carnivora' ], [ 'pub_abbr', 'CSIC' ] )
    {
	my ($param, $value) = @$f;

	my @yes = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&$param=$value",
				    "$param=$value");
	my @no = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&$param=!$value",
				   "$param=!$value");

	cmp_ok( scalar(@yes), '>', 0, "$param=$value found references" );
	same_set_ok( [ field_values('oid', @yes, @no) ], \@base_ids,
		     "$param=$value and $param=!$value together make up the base" );
	is( scalar(@yes) + scalar(@no), scalar(@base), "and they do not overlap" );
    }
};


# Check the parameters that select references by the publication in which they appear,
# and by publication type.

subtest 'publication filters' => sub {
    
    my @base = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1", "base");
    
    return unless @base;
    
    my @base_ids = field_values('oid', @base);
    
    # pub_title matches the title of the publication regardless of case.
    
    my @r1 = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&pub_title=%journal%",
			       "pub_title");
    
    cmp_ok( scalar(@r1), '>', 0, "pub_title found references" );
    same_set_ok( [ field_values('oid', @r1) ],
		 [ map { $_->{oid} } grep { ($_->{pbt} // '') =~ /journal/i } @base ],
		 "pub_title selects the references whose publication title matches" );
    
    # ref_abbr and pub_abbr match an abbreviation in parentheses in the title of the
    # reference or of the publication. Use the first abbreviation found.
    
    foreach my $p ( [ 'ref_abbr', 'tit' ], [ 'pub_abbr', 'pbt' ] )
    {
	my ($param, $field) = @$p;
	my ($abbr) = map { ($_->{$field} // '') =~ /\(([A-Z]{2,})\)/ } @base;
	
	ok( $abbr, "found an abbreviation for $param" ) || next;
	
	my @r = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&$param=$abbr",
				  "$param=$abbr");
	my @expected = grep { ($_->{$field} // '') =~ /\(.*\Q$abbr\E.*\)/i } @base;
	
	same_set_ok( [ field_values('oid', @r) ], [ field_values('oid', @expected) ],
		     "$param selects the references with '$abbr' in parentheses" );
    }
    
    # is_private divides the references into private collections and the rest.
    
    my @r2a = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&is_private=yes",
				"is_private=yes", { no_records_ok => 1 });
    my @r2b = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&is_private=no",
				"is_private=no");
    
    ok( ! grep( { $_->{pty} ne 'instcoll' } @r2a ),
	"is_private=yes selects only museum collections" );
    same_set_ok( [ field_values('oid', @r2a, @r2b) ], \@base_ids,
		 "is_private=yes and is_private=no together make up the base" );
    is( scalar(@r2a) + scalar(@r2b), scalar(@base), "and they do not overlap" );
    
    # Each value of pub_type selects only the references of that type. Together with the
    # references that have no type, they make up the base.
    
    my @TYPES = ('unpublished', 'journal article', 'serial monograph', 'book', 'book chapter',
		 'book/book chapter', 'abstract', 'guidebook', 'compendium', 'news article',
		 'Ph.D. thesis', 'M.S. thesis', 'instcoll');
    
    my (@typed, %by_type);
    
    foreach my $type ( @TYPES )
    {
	(my $value = $type) =~ s/ /%20/g;
	
	my @r = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&pub_type=$value",
				  "pub_type=$type", { no_records_ok => 1 });
	my @bad = grep { ($_->{pty} // '') ne $type } @r;
	
	ok( ! @bad, "pub_type=$type selects only that type" ) ||
	    diag("    for example '$bad[0]{oid}' with '" . ($bad[0]{pty} // '') . "'");
	
	push @typed, @r;
	$by_type{$type} = [ field_values('oid', @r) ];
    }
    
    same_set_ok( [ field_values('oid', @typed, grep { ! $_->{pty} } @base) ], \@base_ids,
		 "the types, with the references that have no type, make up the base" );
    
    # A list of types is the union of those types, and a bad value gets a warning and no
    # records.
    
    my @r3 = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1" .
			       "&pub_type=book,abstract", "pub_type=book,abstract");
    
    same_set_ok( [ field_values('oid', @r3) ], [ @{$by_type{book}}, @{$by_type{abstract}} ],
		 "pub_type=book,abstract is the union of book and abstract" );
    
    $T->fetch_nocheck("/taxa/refs.json?base_name=$SUBTREE_1&pub_type=foo", "bad pub_type");
    
    $T->ok_response_code('200', "bad pub_type gets a 200 response");
    $T->ok_warning_like(qr{bad value 'foo' for 'pub_type'}, "bad pub_type gets a warning");
    $T->ok_no_records("bad pub_type returns no records");
};


# Check the parameters 'ref_match' and 'pub_match', which select references using the
# fulltext indices. They must select the references of the base that refs/list selects
# with the same parameter, with the same relevance scores, and by default in the order
# of those scores. [Added by Claude under the guidance of Michael McClennen:
# taxa/refs did not accept these parameters, which the refs app sends.]

subtest 'fulltext matching' => sub {
    
    my @base = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1", "base");
    
    return unless @base;
    
    my @base_ids = field_values('oid', @base);
    my %matched;
    
    foreach my $p ( [ 'ref_match', $REF_WORD ], [ 'pub_match', $PUB_WORD ] )
    {
	my ($param, $word) = @$p;
	
	my @r = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&$param=$word" .
				  "&show=relevance", "$param");
	my @all = $T->fetch_records("/refs/list.json?$param=$word&show=relevance&limit=all",
				    "refs/list with $param");
	
	my %score = map { $_->{oid} => $_->{rsc} } @all;
	
	cmp_ok( scalar(@r), '>', 0, "$param found references" );
	same_set_ok( [ field_values('oid', @r) ], [ grep { defined $score{$_} } @base_ids ],
		     "$param selects the references of the base that refs/list selects" );
	
	# The relevance scores are the same as from refs/list, and are the default order.
	
	my @scores = field_values('rsc', @r);
	my @wrong = grep { ($score{$_->{oid}} // -1) != ($_->{rsc} // -2) } @r;
	
	ok( ! @wrong, "$param gives the relevance scores that refs/list gives" ) ||
	    diag("    for example '$wrong[0]{oid}'");
	is_deeply( \@scores, [ sort { $b <=> $a } @scores ],
		   "$param orders the references by relevance, highest first" );
	
	$matched{$param} = { map { $_->{oid} => 1 } @r };
    }
    
    # Both together select the references that each selects.
    
    my @r1 = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1" .
			       "&ref_match=$REF_WORD&pub_match=$PUB_WORD", "both", { no_records_ok => 1 });
    
    same_set_ok( [ field_values('oid', @r1) ],
		 [ grep { $matched{ref_match}{$_} && $matched{pub_match}{$_} } @base_ids ],
		 "ref_match and pub_match together select the references that both select" );
    
    # Another order can be given, and 'relevance.asc' reverses the default.
    
    my @r2 = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&ref_match=$REF_WORD" .
			       "&order=pubyr", "order=pubyr");
    my @r3 = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&ref_match=$REF_WORD" .
			       "&show=relevance&order=relevance.asc", "order=relevance.asc");
    
    my @years = field_values('pby', @r2);
    my @scores = field_values('rsc', @r3);
    
    is_deeply( \@years, [ sort { $b <=> $a } @years ], "order=pubyr overrides the default" );
    is_deeply( \@scores, [ sort { $a <=> $b } @scores ],
	       "order=relevance.asc orders by relevance, lowest first" );
    
    # A value without a letter, or one of these with the corresponding title parameter,
    # gets an error.
    
    $T->fetch_nocheck("/taxa/refs.json?base_name=$SUBTREE_1&ref_match=123", "no letter");
    
    $T->ok_response_code('400', "ref_match without a letter gets a 400 response");
    $T->ok_error_like(qr{must contain at least one letter}, "and an error");
    
    $T->fetch_nocheck("/taxa/refs.json?base_name=$SUBTREE_1&pub_match=$PUB_WORD" .
		      "&pub_title=%journal%", "pub_match and pub_title");
    
    $T->ok_response_code('400', "pub_match with pub_title gets a 400 response");
    $T->ok_error_like(qr{you may not specify more than one of 'pub_title', 'pub_match'},
		      "and an error");
};



# Check the parameters that select references by the taxa they are associated with. Every
# reference type is included, so that each step of the query is tested.

subtest 'taxon filters' => sub {
    
    my @base = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_2&ref_type=all",
				 "base");
    
    return unless @base;
    
    my @base_ids = field_values('oid', @base);
    
    # The person who authorized the most taxa in the subtree.
    
    my @taxa = $T->fetch_records("/taxa/list.json?base_name=$SUBTREE_2&show=ent", "taxa");
    my %count;
    $count{$_->{ati}}++ foreach grep { $_->{ati} } @taxa;
    my ($person) = sort { $count{$b} <=> $count{$a} } keys %count;
    
    foreach my $filter ( 'rank=genus', 'extant=no', 'pres=regular',
			 "taxa_authorized_by=$person" )
    {
	my @r = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_2&ref_type=all&$filter",
				  $filter);
	
	cmp_ok( scalar(@r), '>', 0, "$filter found references" );
	subset_ok( [ field_values('oid', @r) ], \@base_ids, "$filter is a subset of the base" );
    }
    
    # The collection references are filtered too.
    
    my @colls = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_2&ref_type=colls",
				  "colls");
    my @colls_genus = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_2" .
					"&ref_type=colls&rank=genus&extant=no",
					"colls of extinct genera");
    
    cmp_ok( scalar(@colls_genus), '>', 0, "found collection references of extinct genera" );
    cmp_ok( scalar(@colls_genus), '<', scalar(@colls), "and fewer than without the filter" );
    
    # taxa/byref shows that the filters select the taxa that taxa/list reports. The name
    # and rank shown for each row are those of the spelling used by the reference, so a
    # genus may be shown under a subgenus spelling.
    
    my @b = $T->fetch_records("/taxa/byref.json?base_name=$SUBTREE_2&ref_type=all" .
			      "&rank=genus&extant=no", "byref extinct genera");
    my @t = $T->fetch_records("/taxa/list.json?base_name=$SUBTREE_2&rank=genus&extant=no",
			      "taxa/list extinct genera");
    
    cmp_ok( scalar(@b), '>', 0, "byref found extinct genera" );
    same_set_ok( [ field_values('tid', @b) ], [ field_values('oid', @t) ],
		 "byref lists the extinct genera that taxa/list reports" );
    ok( ! grep( { $_->{ext} ne '0' } @b ), "every taxon is extinct" );
    
    # For the filters by age, taxa/byref lists the taxa that taxa/list reports, and
    # interval_id selects the same references as interval.
    
    my ($interval) = $T->fetch_records("/intervals/single.json?name=$INTERVAL", "interval");
    my $interval_id = $interval ? $interval->{oid} : 'int:1';
    
    foreach my $filter ( 'max_ma=5', 'min_ma=20', "interval_id=$interval_id" )
    {
	my @b = $T->fetch_records("/taxa/byref.json?base_name=$SUBTREE_2&ref_type=all" .
				  "&$filter", "byref $filter");
	my @t = $T->fetch_records("/taxa/list.json?base_name=$SUBTREE_2&$filter",
				  "taxa/list $filter");
	
	same_set_ok( [ field_values('tid', @b) ], [ field_values('oid', @t) ],
		     "byref $filter lists the taxa that taxa/list reports" );
    }
    
    my @ri = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_2&ref_type=all" .
			       "&interval_id=$interval_id", "interval_id");
    my @rn = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_2&ref_type=all" .
			       "&interval=$INTERVAL", "interval");
    
    same_set_ok( [ field_values('oid', @ri) ], [ field_values('oid', @rn) ],
		 "interval_id selects the same references as interval" );
    
    # 'published' selects the taxa named in published or unpublished sources, and 'depth'
    # the taxa no more than that many levels below the base. For each, taxa/byref lists
    # the taxa that taxa/list reports, and the authority references are those of these
    # taxa. With 'published', only the authority references are listed, because it also
    # tests the other references; this is checked below. With 'depth', taxa/opinions
    # lists opinions about these taxa. 'published' uses $SUBTREE_1, which has taxa named
    # in unpublished sources.
    # [Changed by Claude under the guidance of Michael McClennen: taxa/byref used
    # ref_type=all for 'published' too.]
    
    foreach my $f ( [ $SUBTREE_1, 'published=yes' ], [ $SUBTREE_1, 'published=no' ],
		    [ $SUBTREE_2, 'depth=1' ], [ $SUBTREE_2, 'depth=2' ] )
    {
	my ($base, $filter) = @$f;
	
	my @t = $T->fetch_records("/taxa/list.json?base_name=$base&$filter",
				  "taxa/list $filter");
	my $byref_type = $filter =~ /^published/ ? 'auth' : 'all';
	
	my @b = $T->fetch_records("/taxa/byref.json?base_name=$base&ref_type=$byref_type" .
				  "&$filter", "byref $filter");
	my @r = $T->fetch_records("/taxa/refs.json?base_name=$base&ref_type=auth&$filter",
				  "refs $filter");
	
	same_set_ok( [ field_values('tid', @b) ], [ field_values('oid', @t) ],
		     "byref $filter lists the taxa that taxa/list reports" );
	same_set_ok( [ field_values('oid', @r) ], [ grep { $_ } field_values('rid', @t) ],
		     "refs $filter gives the authorities of those taxa" );
	
	next unless $filter =~ /^depth/;
	
	my @o = $T->fetch_records("/taxa/opinions.json?base_name=$base&$filter",
				  "opinions $filter");
	
	subset_ok( [ field_values('tid', @o) ], [ field_values('oid', @t) ],
		   "opinions $filter are opinions about those taxa" );
    }
    
    # For taxa/byref, taxa/opinions, and occs/opinions, 'published=yes' selects the
    # published references and opinions about taxa named in published sources, and
    # 'published=no' selects all of the others, so that the two values divide the
    # records.
    # [Added by Claude under the guidance of Michael McClennen]
    
    my %taxon_published = map { $_->{oid} => 1 }
	$T->fetch_records("/taxa/list.json?base_name=$SUBTREE_1&published=yes",
			  "taxa/list published=yes");
    my %ref_published = map { $_->{oid} => ($_->{pty} ne 'unpublished') }
	$T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&ref_type=all", "refs");
    
    foreach my $op ( 'byref', 'opinions', 'occs/opinions' )
    {
	my $prefix = $op eq 'byref'    ? "/taxa/byref.json?base_name=$SUBTREE_1&ref_type=all"
		   : $op eq 'opinions' ? "/taxa/opinions.json?base_name=$SUBTREE_1"
				       : "/occs/opinions.json?base_name=$SUBTREE_1";
	my $key = $op eq 'byref' ? sub { "$_[0]{tid} $_[0]{rid} $_[0]{rtp}" }
				 : sub { $_[0]{oid} };
	
	my @all = $T->fetch_records($prefix, "$op");
	my @yes = $T->fetch_records("$prefix&published=yes", "$op published=yes");
	my @no = $T->fetch_records("$prefix&published=no", "$op published=no");
	
	same_set_ok( [ map { $key->($_) } @yes, @no ], [ map { $key->($_) } @all ],
		     "$op published=yes and published=no together make up all records" );
	is( scalar(@yes) + scalar(@no), scalar(@all), "and they do not overlap" );
	
	my @bad_yes = grep { ! $ref_published{$_->{rid}} || ! $taxon_published{$_->{tid}} } @yes;
	my @bad_no = grep { $ref_published{$_->{rid}} && $taxon_published{$_->{tid}} } @no;
	
	ok( ! @bad_yes, "$op published=yes: published, about taxa named in published sources" );
	ok( ! @bad_no, "$op published=no: unpublished, or about taxa named in unpublished sources" );
	ok( grep( { ! $taxon_published{$_->{tid}} } @no ) && grep( { $taxon_published{$_->{tid}} } @no ),
	    "$op published=no includes both kinds" ) if $op =~ /opinions/;
    }
    
    # Bad values get a 400 response.
    
    $T->fetch_nocheck("/taxa/refs.json?base_name=$SUBTREE_2&rank=foo", "bad rank");
    
    $T->ok_response_code('400', "bad rank gets a 400 response");
    $T->ok_error_like(qr{invalid taxonomic rank}, "bad rank gets an error");
    
    $T->fetch_nocheck("/taxa/refs.json?base_name=$SUBTREE_2&pres=foo", "bad pres");
    
    $T->ok_response_code('400', "bad pres gets a 400 response");
};


# Check the parameter 'taxon_status'. For each value, the references must be those of
# exactly the taxa that taxa/list reports for the same parameters, for every type of
# reference, including those of occurrences, specimens, and collections.

subtest 'taxon status' => sub {
    
    my %refs;
    
    foreach my $status ( qw(all valid accepted senior junior invalid) )
    {
	my @t = $T->fetch_records("/taxa/list.json?base_name=$SUBTREE_1&taxon_status=$status",
				  "taxa/list $status");
	my @b = $T->fetch_records("/taxa/byref.json?base_name=$SUBTREE_1&taxon_status=$status" .
				  "&ref_type=all", "byref $status");
	my @r = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&taxon_status=$status" .
				  "&ref_type=all", "refs $status");
	
	same_set_ok( [ field_values('tid', @b) ], [ field_values('oid', @t) ],
		     "taxon_status=$status: byref lists the taxa that taxa/list reports" );
	subset_ok( [ field_values('rid', @b) ], [ field_values('oid', @r) ],
		   "taxon_status=$status: every reference in byref is in refs" );
	
	$refs{$status} = [ field_values('oid', @r) ];
    }
    
    # The separate statuses together make up 'all'.
    
    same_set_ok( [ map { @{$refs{$_}} } qw(senior junior invalid) ], $refs{all},
		 "senior, junior, and invalid together make up all" );
    same_set_ok( [ map { @{$refs{$_}} } qw(senior junior) ], $refs{valid},
		 "senior and junior together make up valid" );
    same_set_ok( $refs{senior}, $refs{accepted}, "senior is the same as accepted" );
};


# Check the parameters that select by the person who authorized, entered, or modified a
# record: the taxa_* parameters apply to the taxa, and the refs_* parameters to the
# references. A person can be given by identifier or by name, and '!' selects the records
# not associated with that person.

subtest 'person filters' => sub {
    
    my @taxa = $T->fetch_records("/taxa/list.json?base_name=$SUBTREE_1&show=ent,entname",
				 "taxa");
    my @base = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&ref_type=all" .
				 "&show=ent,entname", "refs");
    my @byref = $T->fetch_records("/taxa/byref.json?base_name=$SUBTREE_1&ref_type=all",
				  "byref");
    
    return unless @taxa && @base && @byref;
    
    my @base_ids = field_values('oid', @base);
    my @byref_rows = map { "$_->{rid} $_->{tid}" } @byref;
    
    # Use the person who modified the most taxa, and the person who modified the most
    # references, so that every parameter selects some records.
    
    my (%name, %taxa_count, %refs_count);
    
    foreach my $r ( @taxa, @base )
    {
	$name{$r->{ati}} = $r->{ath} if $r->{ati};
	$name{$r->{eni}} = $r->{ent} if $r->{eni};
	$name{$r->{mdi}} = $r->{mdf} if $r->{mdi};
    }
    
    $taxa_count{$_->{mdi}}++ foreach grep { $_->{mdi} } @taxa;
    $refs_count{$_->{mdi}}++ foreach grep { $_->{mdi} } @base;
    
    my ($taxa_person) = sort { $taxa_count{$b} <=> $taxa_count{$a} } keys %taxa_count;
    my ($refs_person) = sort { $refs_count{$b} <=> $refs_count{$a} } keys %refs_count;
    
    ok( $taxa_person && $name{$taxa_person}, "found a person who modified taxa" ) || return;
    ok( $refs_person && $name{$refs_person}, "found a person who modified references" ) ||
	return;
    
    # The fields of a reference that each refs_* parameter tests.
    
    my %REF_FIELDS = ( authorized => ['ati'], entered => ['eni'], modified => ['mdi'],
		       authent => ['ati', 'eni'], touched => ['ati', 'eni', 'mdi'] );
    
    foreach my $kind ( 'taxa', 'refs' )
    {
	my $person = $kind eq 'taxa' ? $taxa_person : $refs_person;
	
	foreach my $action ( qw(authorized entered modified authent touched) )
	{
	    my $param = "${kind}_${action}_by";
	    my $prefix = "/taxa/refs.json?base_name=$SUBTREE_1&ref_type=all";
	    my $byref_prefix = "/taxa/byref.json?base_name=$SUBTREE_1&ref_type=all";
	    
	    my @r = $T->fetch_records("$prefix&$param=$person&show=ent", "$param");
	    my @rn = $T->fetch_records("$prefix&$param=$name{$person}", "$param by name");
	    
	    cmp_ok( scalar(@r), '>', 0, "$param found references" );
	    subset_ok( [ field_values('oid', @r) ], \@base_ids, "$param is a subset of the base" );
	    same_set_ok( [ field_values('oid', @rn) ], [ field_values('oid', @r) ],
			 "$param gives the same references by name and by identifier" );
	    
	    # The person and its negation divide the rows of byref.
	    
	    my @b = $T->fetch_records("$byref_prefix&$param=$person", "byref $param");
	    my @bn = $T->fetch_records("$byref_prefix&$param=!$person", "byref $param negated");
	    
	    my @rows = map { "$_->{rid} $_->{tid}" } @b;
	    my @not_rows = map { "$_->{rid} $_->{tid}" } @bn;
	    my %in_rows = map { $_ => 1 } @rows;
	    my @both = grep { $in_rows{$_} } @not_rows;
	    
	    same_set_ok( [ @rows, @not_rows ], \@byref_rows,
			 "byref $param and its negation together make up the base" );
	    
	    if ( $kind eq 'refs' )
	    {
		my @fields = @{$REF_FIELDS{$action}};
		my @bad = grep { my $r = $_; ! grep { ($r->{$_} // '') eq $person } @fields } @r;
		
		ok( ! @bad, "$param: every reference has the person in " . join(', ', @fields) ) ||
		    diag("    for example '$bad[0]{oid}'");
		ok( ! @both, "byref $param and its negation do not overlap" );
	    }
	    
	    # The taxa_* parameters select the taxa that taxa/list reports.
	    
	    else
	    {
		my @t = $T->fetch_records("/taxa/list.json?base_name=$SUBTREE_1&$param=$person",
					  "taxa/list $param");
		
		same_set_ok( [ field_values('tid', @b) ], [ field_values('oid', @t) ],
			     "byref $param lists the taxa that taxa/list reports" );
		ok( ! @both, "byref $param and its negation do not overlap" ) ||
		    diag("    " . scalar(@both) . " rows in both, for example '$both[0]'");
	    }
	}
    }
};


# Check taxa/byref, which lists the taxa under each reference.

subtest 'taxa by reference' => sub {
    
    my @refs = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_2&ref_type=all",
				 "refs");
    my @byref = $T->fetch_records("/taxa/byref.json?base_name=$SUBTREE_2&ref_type=all",
				  "byref");
    
    return unless @refs && @byref;
    
    my @bad = grep { $_->{rid} !~ /^ref:\d+$/ || $_->{tid} !~ /^txn:\d+$/ || ! $_->{nam} } @byref;
    
    ok( ! @bad, "every byref record has a reference, a taxon, and a name" );
    
    # Every reference in byref is in refs. The only ones missing from byref are
    # collection references, which are not associated with a particular taxon.
    
    my %in_byref = map { $_ => 1 } field_values('rid', @byref);
    my @refs_only = grep { ! $in_byref{$_->{oid}} } @refs;
    
    subset_ok( [ keys %in_byref ], [ field_values('oid', @refs) ],
	       "every reference in byref is in refs" );
    ok( ! grep( { $_->{rtp} ne 'P' } @refs_only ),
	"the references missing from byref are all collection references" ) ||
	diag("    for example '$refs_only[0]{oid}' with '$refs_only[0]{rtp}'");
    
    # The references of each type in byref have the right taxa: a reference given for the
    # authority of a taxon must be the authority given by taxa/single.
    
    my @auth = grep { $_->{rtp} eq 'A' } @byref;
    
    foreach my $r ( @auth[0..2] )
    {
	my ($t) = $T->fetch_records("/taxa/single.json?id=$r->{tid}", "taxa/single");
	is( $t->{rid}, $r->{rid}, "the authority of '$r->{nam}' is '$r->{rid}'" );
    }
};


# Check the output blocks of taxa/byref. Each one must add and remove the same fields as
# it does for taxa/list.

subtest 'taxa by reference output blocks' => sub {
    
    my @BLOCKS = qw(full attr app common parent immparent acconly size class classext
		    subcounts ecospace ttaph etbasis pages locality type disc seq img ref
		    refattr ent entname crmod);
    
    # Return a hash of the fields that have a value in at least one of a list of records.
    
    my $fields = sub {
	my %fields;
	foreach my $r ( @_ )
	{
	    $fields{$_} = 1 foreach grep { defined $r->{$_} && $r->{$_} ne '' } keys %$r;
	}
	return \%fields;
    };
    
    # Return the lists of fields added and removed, compared with the base.
    
    my $changes = sub {
	my ($base, $with) = @_;
	return ( [ sort grep { ! $base->{$_} } keys %$with ],
		 [ sort grep { ! $with->{$_} } keys %$base ] );
    };
    
    my @base_b = $T->fetch_records("/taxa/byref.json?base_name=$SUBTREE_1", "byref");
    my @base_t = $T->fetch_records("/taxa/list.json?base_name=$SUBTREE_1", "taxa/list");
    
    return unless @base_b && @base_t;
    
    my $base_b = $fields->(@base_b);
    my $base_t = $fields->(@base_t);
    
    foreach my $block ( @BLOCKS )
    {
	my @b = $T->fetch_records("/taxa/byref.json?base_name=$SUBTREE_1&show=$block",
				  "byref show=$block");
	my @t = $T->fetch_records("/taxa/list.json?base_name=$SUBTREE_1&show=$block",
				  "taxa/list show=$block");
	
	my ($added_b, $removed_b) = $changes->($base_b, $fields->(@b));
	my ($added_t, $removed_t) = $changes->($base_t, $fields->(@t));
	
	same_list_ok( $added_b, $added_t, "show=$block adds the same fields as for taxa/list" );
	same_list_ok( $removed_b, $removed_t,
		      "show=$block removes the same fields as for taxa/list" );
    }
};


# Check the parameter 'order' for taxa/byref. Each value is checked against the order
# that taxa/list gives for the same value, by the field it sorts on: each row must come
# no earlier than the one before it, in the order in which taxa/list lists the values of
# that field. The field is taken from the taxon of each row, as reported by taxa/list,
# except for the attribution and the dates, which are taken from the row itself.

subtest 'taxa by reference order' => sub {
    
    my %ORDER = ( hierarchy => ['lsq', 'taxon'], name => ['name', 'taxon'],
		  'name.desc' => ['name', 'taxon'], firstapp => ['fea', 'taxon'],
		  'firstapp.asc' => ['fea', 'taxon'], lastapp => ['lla', 'taxon'],
		  n_occs => ['noc', 'taxon'], size => ['siz', 'taxon'],
		  extsize => ['exs', 'taxon'], extant => ['ext', 'taxon'],
		  pubyr => ['year', 'row'], 'pubyr.asc' => ['year', 'row'],
		  author => ['author', 'row'], created => ['dcr', 'row'],
		  'created.asc' => ['dcr', 'row'], modified => ['dmd', 'row'] );
    
    my $show = 'show=app,size,attr,crmod,seq';
    
    my @taxa = $T->fetch_records("/taxa/list.json?base_name=$SUBTREE_1&$show", "taxa");
    
    return unless @taxa;
    
    my %taxon = map { $_->{oid} => $_ } @taxa;
    
    # Return the value of the specified field of a record. The year and the author come
    # from the attribution.
    
    my $key = sub {
	my ($r, $field) = @_;
	my $attr = $r->{att} // '';
	return $attr =~ /(\d{4})/ ? $1 : undef if $field eq 'year';
	return $attr =~ /^\(?(.*?)[\s,]+\d/ ? fold($1) : undef if $field eq 'author';
	return fold($r->{nam}) if $field eq 'name';
	return $r->{$field};
    };
    
    foreach my $order ( sort keys %ORDER )
    {
	my ($field, $source) = @{$ORDER{$order}};
	
	my @t = $T->fetch_records("/taxa/list.json?base_name=$SUBTREE_1&order=$order&$show",
				  "taxa/list order=$order");
	my @b = $T->fetch_records("/taxa/byref.json?base_name=$SUBTREE_1&order=$order" .
				  "&$show", "byref order=$order");
	
	# The position of each value in the order given by taxa/list.
	
	my (%rank, $n);
	
	foreach my $value ( map { $key->($_, $field) } @t )
	{
	    $rank{$value} //= $n++ if defined $value && $value ne '';
	}
	
	my @ranks = grep { defined } map { my $r = $source eq 'taxon' ? $taxon{$_->{tid}} : $_;
					  my $value = $key->($r || { }, $field);
					  defined $value ? $rank{$value} : undef } @b;
	my @bad = grep { $ranks[$_] < $ranks[$_-1] } 1..$#ranks;
	
	cmp_ok( scalar(@ranks), '>', 100, "byref order=$order: found values of '$field'" );
	ok( ! @bad, "byref order=$order lists the rows in the order of taxa/list" ) ||
	    diag("    " . scalar(@bad) . " rows out of order");
    }
    
    # 'ref' lists the rows by reference identifier.
    
    my @r = $T->fetch_records("/taxa/byref.json?base_name=$SUBTREE_1&order=ref", "order=ref");
    my @ids = map { $_->{rid} =~ /(\d+)/ } @r;
    
    ok( ! grep( { $ids[$_] < $ids[$_-1] } 1..$#ids ), "order=ref lists the rows by reference" );
};


# Check the references of occurrences and specimens, which are computed by the same code
# with filters on the taxa of the occurrences.

subtest 'occurrence and specimen references' => sub {
    
    my @occs = $T->fetch_records("/occs/refs.json?base_name=$SUBTREE_2&ref_type=all",
				 "occs/refs");
    
    return unless @occs;
    
    my @occ_ids = field_values('oid', @occs);
    
    foreach my $filter ( 'extant=no', 'pres=regular' )
    {
	my @r = $T->fetch_records("/occs/refs.json?base_name=$SUBTREE_2&ref_type=all&$filter",
				  "occs/refs $filter");
	
	cmp_ok( scalar(@r), '>', 0, "occs/refs $filter found references" );
	subset_ok( [ field_values('oid', @r) ], \@occ_ids,
		   "occs/refs $filter is a subset of occs/refs" );
    }
    
    my @b = $T->fetch_records("/occs/taxabyref.json?base_name=$SUBTREE_2&extant=no",
			      "occs/taxabyref extant=no");
    
    cmp_ok( scalar(@b), '>', 0, "occs/taxabyref extant=no found taxa" );
    ok( ! grep( { $_->{ext} ne '0' } @b ), "every taxon is extinct" );
    
    $T->fetch_nocheck("/occs/taxabyref.json?base_name=$SUBTREE_2&pres=form",
		      "occs/taxabyref pres=form");
    
    $T->ok_response_code('200', "occs/taxabyref pres=form gets a 200 response");
    
    # With 'depth', occs/taxabyref and occs/opinions list those of their taxa that
    # taxa/list reports for the same depth, and occs/refs gives a subset of its
    # references. Without a base taxon, 'depth' gets a 400 response.
    # [Added by Claude under the guidance of Michael McClennen]
    
    my @all_b = $T->fetch_records("/occs/taxabyref.json?base_name=$SUBTREE_2",
				  "occs/taxabyref");
    my @all_o = $T->fetch_records("/occs/opinions.json?base_name=$SUBTREE_2",
				  "occs/opinions");
    my @all_t = $T->fetch_records("/occs/taxa.json?base_name=$SUBTREE_2", "occs/taxa");
    
    foreach my $depth ( 1, 2 )
    {
	my %in_depth = map { $_ => 1 }
	    field_values('oid', $T->fetch_records("/taxa/list.json?base_name=$SUBTREE_2&" .
						  "depth=$depth", "taxa/list depth=$depth"));
	
	my @db = $T->fetch_records("/occs/taxabyref.json?base_name=$SUBTREE_2&depth=$depth",
				   "occs/taxabyref depth=$depth");
	my @do = $T->fetch_records("/occs/opinions.json?base_name=$SUBTREE_2&depth=$depth",
				   "occs/opinions depth=$depth");
	my @dr = $T->fetch_records("/occs/refs.json?base_name=$SUBTREE_2&ref_type=all&" .
				   "depth=$depth", "occs/refs depth=$depth");
	
	same_set_ok( [ field_values('tid', @db) ],
		     [ grep { $in_depth{$_} } field_values('tid', @all_b) ],
		     "occs/taxabyref depth=$depth lists the taxa within that depth" );
	same_set_ok( [ field_values('tid', @do) ],
		     [ grep { $in_depth{$_} } field_values('tid', @all_o) ],
		     "occs/opinions depth=$depth lists the opinions on those taxa" );
	subset_ok( [ field_values('oid', @dr) ], \@occ_ids,
		   "occs/refs depth=$depth is a subset of occs/refs" );
	
	# occs/taxa computes its taxa separately, but must select them in the same way.
	# Its nodes for unspecified taxa, such as 'txn:NF1', are left out of the check.
	# [Added by Claude under the guidance of Michael McClennen]
	
	my @dt = $T->fetch_records("/occs/taxa.json?base_name=$SUBTREE_2&depth=$depth",
				   "occs/taxa depth=$depth");
	
	same_set_ok( [ grep { /^txn:\d/ } field_values('oid', @dt) ],
		     [ grep { /^txn:\d/ && $in_depth{$_} } field_values('oid', @all_t) ],
		     "occs/taxa depth=$depth lists the taxa within that depth" );
	
	# The occurrence and specimen references are computed without Taxonomy.pm when
	# no other type is selected. With 'depth', they must be the same as when it is
	# used. $SUBTREE_1 is used, because it has specimens.
	# [Added by Claude under the guidance of Michael McClennen]
	
	foreach my $t ( [ 'occs', 'O' ], [ 'specs', 'S' ] )
	{
	    my ($type, $code) = @$t;
	    
	    my @direct = $T->fetch_records("/$type/refs.json?base_name=$SUBTREE_1&" .
					   "ref_type=$type&depth=$depth",
					   "$type/refs ref_type=$type depth=$depth");
	    my @with = $T->fetch_records("/$type/refs.json?base_name=$SUBTREE_1&" .
					 "ref_type=$type,auth&depth=$depth",
					 "$type/refs ref_type=$type,auth depth=$depth");
	    
	    same_set_ok( [ field_values('oid', @direct) ],
			 [ field_values('oid', grep { $_->{rtp} =~ /$code/ } @with) ],
			 "$type/refs ref_type=$type depth=$depth gives the same references " .
			 "as with auth" );
	}
    }
    
    $T->fetch_nocheck("/occs/taxabyref.json?taxon_name=$SUBTREE_2&depth=1",
		      "occs/taxabyref depth without base");
    
    $T->ok_response_code('400', "depth without a base taxon gets a 400 response");
    
    $T->fetch_nocheck("/occs/taxa.json?taxon_name=$SUBTREE_2&depth=1",
		      "occs/taxa depth without base");
    
    $T->ok_response_code('400', "occs/taxa depth without a base taxon gets a 400 response");
    
    # For occs/taxa, 'published' selects the occurrences based on published or
    # unpublished sources, so the two values divide the occurrences of the base taxon.
    # occs/prevalence does not accept it.
    # [Added by Claude under the guidance of Michael McClennen]
    
    my %n_occs;
    
    foreach my $value ( 'all', 'yes', 'no' )
    {
	my $param = $value eq 'all' ? '' : "&published=$value";
	my ($base_record) = grep { $_->{nam} eq $SUBTREE_2 }
	    $T->fetch_records("/occs/taxa.json?base_name=$SUBTREE_2$param",
			      "occs/taxa published=$value");
	
	$n_occs{$value} = $base_record ? $base_record->{noc} : undef;
    }
    
    ok( defined $n_occs{all} && $n_occs{yes} && $n_occs{yes} + $n_occs{no} == $n_occs{all},
	"occs/taxa published=yes and published=no divide the occurrences" );
    
    $T->fetch_nocheck("/occs/prevalence.json?base_name=$SUBTREE_2&published=yes",
		      "occs/prevalence published");
    
    $T->ok_response_code('400', "occs/prevalence published gets a 400 response");
    
    foreach my $type ( 'occs', 'specs' )
    {
	$T->fetch_nocheck("/$type/refs.json?taxon_name=$SUBTREE_1&depth=1",
			  "$type/refs depth without base");
	
	$T->ok_response_code('400', "$type/refs depth without a base taxon gets a 400 " .
			     "response");
    }
    
    my @s = $T->fetch_records("/specs/refs.json?base_name=$SUBTREE_1&pres=regular",
			      "specs/refs pres=regular");
    
    cmp_ok( scalar(@s), '>', 0, "specs/refs pres=regular found references" );
    
    # The reference types other than 'specs', 'occs', and 'colls' are computed by
    # Taxonomy.pm. With 'ref_type=all', the specimen references must be the same as with
    # 'ref_type=specs', which does not use it. The authority references must be some of
    # those of taxa/refs, and 'depth' must select some of them.
    # [Added by Claude under the guidance of Michael McClennen]
    
    my @sp = $T->fetch_records("/specs/refs.json?base_name=$SUBTREE_1&ref_type=specs",
			       "specs/refs ref_type=specs");
    my @sa = $T->fetch_records("/specs/refs.json?base_name=$SUBTREE_1&ref_type=all",
			       "specs/refs ref_type=all");
    my @su = $T->fetch_records("/specs/refs.json?base_name=$SUBTREE_1&ref_type=auth",
			       "specs/refs ref_type=auth");
    my @sd = $T->fetch_records("/specs/refs.json?base_name=$SUBTREE_1&ref_type=auth&" .
			       "depth=1", "specs/refs ref_type=auth depth=1");
    my @ta = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&ref_type=auth",
			       "taxa/refs ref_type=auth");
    
    same_set_ok( [ field_values('oid', grep { $_->{rtp} =~ /S/ } @sa) ],
		 [ field_values('oid', @sp) ],
		 "specs/refs ref_type=all gives the specimen references of ref_type=specs" );
    subset_ok( [ field_values('oid', @su) ], [ field_values('oid', @ta) ],
	       "specs/refs ref_type=auth gives authorities from taxa/refs" );
    cmp_ok( scalar(@sd), '>', 0, "specs/refs depth=1 found references" );
    subset_ok( [ field_values('oid', @sd) ], [ field_values('oid', @su) ],
	       "specs/refs depth=1 is a subset of specs/refs" );
    
    $T->fetch_nocheck("/specs/refs.json?base_name=$SUBTREE_1&ref_type=all&show=counts",
		      "specs/refs show=counts");
    
    $T->ok_response_code('200', "specs/refs show=counts gets a 200 response");
    
    # The specimen references are those of the specimens that specs/list returns, which
    # by default uses only the latest identification of each specimen.
    # [Added by Claude under the guidance of Michael McClennen]

    my @sl = $T->fetch_records("/specs/list.json?base_name=$SUBTREE_1", "specs/list");

    same_set_ok( [ field_values('oid', @sp) ], [ grep { $_ } field_values('rid', @sl) ],
		 "specs/refs ref_type=specs gives the references of specs/list" );
};


# Check the parameters 'idtype' and 'idqual', which select the identifications of
# occurrences whose references are returned. The occurrence references for each value
# must be the same as those from occs/refs.

subtest 'occurrence identifications' => sub {
    
    my $prefix = "/taxa/refs.json?base_name=$SUBTREE_1&ref_type=occs";
    my (%idtype, %idqual);
    
    foreach my $idtype ( qw(latest orig reid all) )
    {
	my @r = $T->fetch_records("$prefix&idtype=$idtype", "idtype=$idtype");
	my @o = $T->fetch_records("/occs/refs.json?base_name=$SUBTREE_1&idtype=$idtype",
				  "occs/refs idtype=$idtype");
	
	$idtype{$idtype} = [ field_values('oid', @r) ];
	
	same_set_ok( $idtype{$idtype}, [ field_values('oid', @o) ],
		     "idtype=$idtype selects the references that occs/refs does" );
    }
    
    my @default = $T->fetch_records($prefix, "default");
    
    same_set_ok( [ field_values('oid', @default) ], $idtype{latest},
		 "the default is idtype=latest" );
    
    foreach my $idtype ( qw(latest orig reid) )
    {
	subset_ok( $idtype{$idtype}, $idtype{all}, "idtype=$idtype is a subset of idtype=all" );
    }
    
    foreach my $idqual ( qw(any certain genus_certain uncertain new) )
    {
	my @r = $T->fetch_records("$prefix&idqual=$idqual", "idqual=$idqual");
	my @o = $T->fetch_records("/occs/refs.json?base_name=$SUBTREE_1&idqual=$idqual",
				  "occs/refs idqual=$idqual");
	
	$idqual{$idqual} = [ field_values('oid', @r) ];
	
	same_set_ok( $idqual{$idqual}, [ field_values('oid', @o) ],
		     "idqual=$idqual selects the references that occs/refs does" );
    }
    
    same_set_ok( $idqual{any}, $idtype{latest}, "the default is idqual=any" );
    subset_ok( $idqual{certain}, $idqual{genus_certain},
	       "idqual=certain is a subset of idqual=genus_certain" );
    
    foreach my $idqual ( qw(genus_certain uncertain new) )
    {
	subset_ok( $idqual{$idqual}, $idqual{any}, "idqual=$idqual is a subset of idqual=any" );
    }
    
    # For the records computed by Taxonomy.pm from the taxa of the occurrences or
    # specimens, 'idtype=all' must give exactly the records of 'latest', 'orig', and
    # 'reid' together.
    # [Added by Claude under the guidance of Michael McClennen]
    
    foreach my $t ( [ 'occs/refs', 'ref_type=auth', 'oid' ],
		    [ 'specs/refs', 'ref_type=auth', 'oid' ],
		    [ 'occs/taxabyref', 'ref_type=occs', 'tid' ] )
    {
	my ($op, $type, $field) = @$t;
	my (%by_idtype, @union);
	
	foreach my $idtype ( qw(latest orig reid all) )
	{
	    my @r = $T->fetch_records("/$op.json?base_name=$SUBTREE_1&$type&idtype=$idtype",
				      "$op $type idtype=$idtype");
	    
	    $by_idtype{$idtype} = [ field_values($field, @r) ];
	    push @union, @{$by_idtype{$idtype}} unless $idtype eq 'all';
	}
	
	same_set_ok( $by_idtype{all}, \@union,
		     "$op $type idtype=all gives the records of the other values together" );
    }
    
    # taxa/byref lists the taxa of the same identifications.
    
    my @b = $T->fetch_records("/taxa/byref.json?base_name=$SUBTREE_1&ref_type=occs" .
			      "&idtype=reid", "byref idtype=reid");
    
    subset_ok( [ field_values('rid', @b) ], $idtype{reid},
	       "byref idtype=reid lists the references of idtype=reid" );
    
    # Bad values get a 400 response.
    
    $T->fetch_nocheck("$prefix&idtype=foo", "bad idtype");
    
    $T->ok_response_code('400', "bad idtype gets a 400 response");
    
    $T->fetch_nocheck("$prefix&idqual=foo", "bad idqual");
    
    $T->ok_response_code('400', "bad idqual gets a 400 response");
};


# Check the parameter 'rel', which selects references for taxa related to the ones given.

subtest 'related taxa' => sub {
    
    # The authority references of the parents of a taxon include those of the taxon
    # itself and of each parent listed by taxa/list.
    
    my @self = $T->fetch_records("/taxa/refs.json?name=$SINGLE_TAXON&ref_type=auth", "self");
    my @parents = $T->fetch_records("/taxa/refs.json?name=$SINGLE_TAXON&rel=all_parents" .
				    "&ref_type=auth", "all_parents");
    my @taxa = $T->fetch_records("/taxa/list.json?name=$SINGLE_TAXON&rel=all_parents",
				 "taxa/list all_parents");
    
    return unless @self && @parents && @taxa;
    
    subset_ok( [ field_values('oid', @self) ], [ field_values('oid', @parents) ],
	       "the parents' references include the taxon's own" );
    subset_ok( [ grep { $_ } field_values('rid', @taxa) ], [ field_values('oid', @parents) ],
	       "the parents' references include the authority of each parent" );
    
    # With 'immediate', the parents are followed through junior synonyms instead of their
    # senior synonyms, so the list can differ.
    
    my @imm = $T->fetch_records("/taxa/refs.json?name=$SINGLE_TAXON&rel=all_parents" .
				"&immediate&ref_type=auth", "immediate parents");
    my @imm_taxa = $T->fetch_records("/taxa/list.json?name=$SINGLE_TAXON&rel=all_parents" .
				     "&immediate", "taxa/list immediate parents");
    
    subset_ok( [ grep { $_ } field_values('rid', @imm_taxa) ], [ field_values('oid', @imm) ],
	       "the immediate parents' references include the authority of each one" );
    
    # The classification references of a taxon and its synonyms are those of the
    # classification opinions.
    
    my @syn = $T->fetch_records("/taxa/refs.json?name=$SYNONYMS&rel=synonyms&ref_type=class",
				"synonyms");
    my @syn_ops = $T->fetch_records("/taxa/opinions.json?name=$SYNONYMS&rel=synonyms" .
				    "&op_type=class", "synonym opinions");
    
    cmp_ok( scalar(@syn_ops), '>', 1, "found more than one classification opinion" );
    same_set_ok( [ field_values('oid', @syn) ], [ field_values('rid', @syn_ops) ],
		 "the synonyms' references are those of their opinions" );
    
    # The authority references of the variants of a name are those of each variant.
    
    my @var = $T->fetch_records("/taxa/refs.json?name=$VARIANTS&rel=variants&ref_type=auth",
				"variants");
    my @var_taxa = $T->fetch_records("/taxa/list.json?name=$VARIANTS&rel=variants",
				     "taxa/list variants");
    
    cmp_ok( scalar(@var_taxa), '>', 1, "found more than one variant" );
    same_set_ok( [ field_values('oid', @var) ], [ field_values('rid', @var_taxa) ],
		 "the variants' references are their authorities" );
    
    # The authority references of the children of a taxon are those of each child, and
    # rel=all_children selects the same references as base_name.
    
    my @ch = $T->fetch_records("/taxa/refs.json?name=$SUBTREE_1&rel=children&ref_type=auth",
			       "children");
    my @ch_taxa = $T->fetch_records("/taxa/list.json?name=$SUBTREE_1&rel=children",
				    "taxa/list children");
    
    same_set_ok( [ field_values('oid', @ch) ], [ grep { $_ } field_values('rid', @ch_taxa) ],
		 "the children's references are their authorities" );
    
    my @all_ch = $T->fetch_records("/taxa/refs.json?name=$SUBTREE_1&rel=all_children" .
				   "&ref_type=all", "all_children");
    my @base = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1&ref_type=all",
				 "base_name");
    
    same_set_ok( [ field_values('oid', @all_ch) ], [ field_values('oid', @base) ],
		 "rel=all_children selects the same references as base_name" );
    
    # For each value of rel, taxa/byref lists the taxa that taxa/list reports.
    
    foreach my $rel ( qw(exact current variants senior accepted synonyms children
			 all_children parent immpar all_parents) )
    {
	my $name = $rel eq 'children' ? $SUBTREE_1 : $IMMEDIATE;
	
	my @b = $T->fetch_records("/taxa/byref.json?name=$name&rel=$rel&ref_type=all",
				  "byref rel=$rel");
	my @t = $T->fetch_records("/taxa/list.json?name=$name&rel=$rel", "taxa/list rel=$rel");
	
	same_set_ok( [ field_values('tid', @b) ], [ field_values('oid', @t) ],
		     "byref rel=$rel lists the taxa that taxa/list reports" );
    }
    
    # rel=common selects the records of the common ancestor of the given taxa, which must
    # be the one taxa/list reports. Its references are those of that taxon by name.
    
    my $pair = "$SUBTREE_1,$SUBTREE_2";
    
    my @common = $T->fetch_records("/taxa/list.json?name=$pair&rel=common",
				   "taxa/list rel=common");
    my @rc = $T->fetch_records("/taxa/refs.json?name=$pair&rel=common&ref_type=auth",
			       "rel=common");
    my @bc = $T->fetch_records("/taxa/byref.json?name=$pair&rel=common&ref_type=all",
			       "byref rel=common");
    my @oc = $T->fetch_records("/taxa/opinions.json?name=$pair&rel=common",
			       "opinions rel=common");
    
    is( scalar(@common), 1, "taxa/list rel=common reports one taxon" );
    same_set_ok( [ field_values('oid', @rc) ], [ grep { $_ } field_values('rid', @common) ],
		 "rel=common gives the authority of the common ancestor" );
    same_set_ok( [ field_values('tid', @bc) ], [ field_values('oid', @common) ],
		 "byref rel=common lists the taxon that taxa/list reports" );
    same_set_ok( [ field_values('tid', @oc) ], [ field_values('oid', @common) ],
		 "opinions rel=common are opinions about that taxon" );
    
    if ( @common )
    {
	my @ra = $T->fetch_records("/taxa/refs.json?name=$pair&rel=common&ref_type=all",
				   "rel=common all types");
	my @rn = $T->fetch_records("/taxa/refs.json?name=$common[0]{nam}&ref_type=all",
				   "the common ancestor by name");
	
	same_set_ok( [ field_values('oid', @ra) ], [ field_values('oid', @rn) ],
		     "rel=common selects the references of '$common[0]{nam}'" );
    }
    
    # A bad value gets a 400 response.
    
    $T->fetch_nocheck("/taxa/refs.json?base_name=$SUBTREE_2&rel=foo", "bad rel");
    
    $T->ok_response_code('400', "bad rel gets a 400 response");
    $T->ok_error_like(qr{bad value 'foo' for 'rel'}, "bad rel gets an error");
};


# Check the parameter 'variant', which selects the authority references of either the
# current variant of each name or all of its variants.

subtest 'name variants' => sub {
    
    my $prefix = "/taxa/refs.json?base_name=$SUBTREE_1&ref_type=auth";
    
    my @rc = $T->fetch_records("$prefix&variant=current", "variant=current");
    my @ra = $T->fetch_records("$prefix&variant=all", "variant=all");
    my @rd = $T->fetch_records($prefix, "default");
    my @tc = $T->fetch_records("/taxa/list.json?base_name=$SUBTREE_1", "taxa/list");
    my @ta = $T->fetch_records("/taxa/list.json?base_name=$SUBTREE_1&variant=all",
			       "taxa/list variant=all");
    
    return unless @rc && @ra;
    
    same_set_ok( [ field_values('oid', @rd) ], [ field_values('oid', @rc) ],
		 "the default is variant=current" );
    same_set_ok( [ field_values('oid', @rc) ], [ grep { $_ } field_values('rid', @tc) ],
		 "variant=current gives the authorities of the names taxa/list reports" );
    same_set_ok( [ field_values('oid', @ra) ], [ grep { $_ } field_values('rid', @ta) ],
		 "variant=all gives the authorities of every variant" );
    cmp_ok( scalar(@ra), '>', scalar(@rc), "variant=all gives more references" );
    
    # A bad value gets a 400 response.
    
    $T->fetch_nocheck("$prefix&variant=foo", "bad variant");
    
    $T->ok_response_code('400', "bad variant gets a 400 response");
};


# Check the parameters that select the base set of taxa, other than 'name' and
# 'base_name'.

subtest 'taxon selectors' => sub {
    
    my ($taxon) = $T->fetch_records("/taxa/single.json?name=$SUBTREE_1", "taxa/single");
    
    return unless $taxon;
    
    my @r1 = $T->fetch_records("/taxa/refs.json?name=$SUBTREE_1&ref_type=all", "name");
    my @r2 = $T->fetch_records("/taxa/refs.json?taxon_name=$SUBTREE_1&ref_type=all",
			       "taxon_name");
    my @r3 = $T->fetch_records("/taxa/refs.json?taxon_id=$taxon->{oid}&ref_type=all",
			       "taxon_id");
    my @r4 = $T->fetch_records("/taxa/refs.json?id=$taxon->{oid}&ref_type=all", "id");
    
    my @name_ids = field_values('oid', @r1);
    
    same_set_ok( [ field_values('oid', @r2) ], \@name_ids, "taxon_name is the same as name" );
    same_set_ok( [ field_values('oid', @r3) ], \@name_ids, "taxon_id selects the same taxon" );
    same_set_ok( [ field_values('oid', @r4) ], \@name_ids, "id is the same as taxon_id" );
    
    my @r5 = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1", "base_name");
    my @r6 = $T->fetch_records("/taxa/refs.json?base_id=$taxon->{oid}", "base_id");
    
    same_set_ok( [ field_values('oid', @r6) ], [ field_values('oid', @r5) ],
		 "base_id selects the same references as base_name" );
    
    # all_taxa and all_records select every taxon. Without a filter on the references
    # they take too long, so these use ref_pubyr.
    
    my $filter = "ref_pubyr=1758&ref_type=auth";
    
    my @r7 = $T->fetch_records("/taxa/refs.json?all_taxa&$filter", "all_taxa");
    my @r8 = $T->fetch_records("/taxa/refs.json?all_records&$filter", "all_records");
    my @r9 = $T->fetch_records("/taxa/refs.json?all_taxa&variant=all&$filter",
			       "all_taxa variant=all");
    
    ok( @r7 && ! grep( { $_->{pby} ne '1758' } @r7 ), "all_taxa found references from 1758" );
    same_set_ok( [ field_values('oid', @r8) ], [ field_values('oid', @r9) ],
		 "all_records is the same as all_taxa with variant=all" );
    subset_ok( [ field_values('oid', @r7) ], [ field_values('oid', @r8) ],
	       "all_taxa is a subset of all_records" );
    
    my @b = $T->fetch_records("/taxa/byref.json?all_taxa&$filter", "byref all_taxa");
    
    cmp_ok( scalar(@b), '>', 100, "byref all_taxa found more than 100 taxa" );
    subset_ok( [ field_values('rid', @b) ], [ field_values('oid', @r8) ],
	       "byref all_taxa lists the references of all_records" );
};


# Check the parameters that modify the selection of a subtree: an excluded subtree, an
# interval, 'immediate', and common names.

subtest 'subtree parameters' => sub {
    
    # With an excluded subtree and an interval, the authority references are those of the
    # taxa that taxa/list selects with the same parameters.
    
    my @r1 = $T->fetch_records("/taxa/refs.json?base_name=$EXCLUSION&interval=$INTERVAL" .
			       "&ref_type=auth", "exclusion and interval");
    my @t1 = $T->fetch_records("/taxa/list.json?base_name=$EXCLUSION&interval=$INTERVAL",
			       "taxa/list exclusion and interval");
    
    return unless @r1 && @t1;
    
    same_set_ok( [ field_values('oid', @r1) ], [ grep { $_ } field_values('rid', @t1) ],
		 "the references are the authorities of the selected taxa" );
    
    # exclude_id does the same as '^'.
    
    my ($excluded) = $T->fetch_records("/taxa/single.json?name=$EXCLUDED", "excluded taxon");
    my ($base) = split /\^/, $EXCLUSION;
    
    my @r2 = $T->fetch_records("/taxa/refs.json?base_name=$base&exclude_id=$excluded->{oid}" .
			       "&interval=$INTERVAL&ref_type=auth", "exclude_id");
    
    same_set_ok( [ field_values('oid', @r2) ], [ field_values('oid', @r1) ],
		 "exclude_id selects the same references as '^'" );
    
    # 'immediate' leaves out the taxa below the senior synonym, so it selects fewer
    # references, all of which are selected without it.
    
    my @r3a = $T->fetch_records("/taxa/refs.json?base_name=$IMMEDIATE", "without immediate");
    my @r3b = $T->fetch_records("/taxa/refs.json?base_name=$IMMEDIATE&immediate",
				"with immediate");
    
    cmp_ok( scalar(@r3b), '<', scalar(@r3a), "immediate selects fewer references" );
    subset_ok( [ field_values('oid', @r3b) ], [ field_values('oid', @r3a) ],
	       "and all of them are selected without it" );
    
    # A common name selects the same references as the scientific name.
    
    my @r4a = $T->fetch_records("/taxa/refs.json?base_name=$COMMON_TAXON", "scientific name");
    my @r4b = $T->fetch_records("/taxa/refs.json?base_name=$COMMON_NAME&common=EN",
				"common name");
    
    same_set_ok( [ field_values('oid', @r4b) ], [ field_values('oid', @r4a) ],
		 "the common name selects the same references as the scientific name" );
    
    # Bad values get a 400 response, or a warning.
    
    $T->fetch_nocheck("/taxa/refs.json?base_name=$SUBTREE_2&interval=foo", "bad interval");
    
    $T->ok_response_code('400', "bad interval gets a 400 response");
    
    $T->fetch_nocheck("/taxa/refs.json?base_name=$SUBTREE_2&exclude_id=foo", "bad exclude_id");
    
    $T->ok_response_code('200', "bad exclude_id gets a 200 response");
    $T->ok_warning_like(qr{foo}, "bad exclude_id gets a warning");
};


# Check the parameters that select by the date a record was created or modified. Each pair
# divides the records in two.

subtest 'date filters' => sub {
    
    my @r = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1", "refs");
    my @ra = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1" .
			       "&refs_modified_before=2015&show=crmod", "refs modified before");
    my @rb = $T->fetch_records("/taxa/refs.json?base_name=$SUBTREE_1" .
			       "&refs_modified_after=2015&show=crmod", "refs modified after");
    
    ok( ! grep( { $_->{dmd} ge '2015' } @ra ), "refs_modified_before has no later date" );
    ok( ! grep( { $_->{dmd} lt '2015' } @rb ), "refs_modified_after has no earlier date" );
    same_set_ok( [ field_values('oid', @ra, @rb) ], [ field_values('oid', @r) ],
		 "together they make up the base" );
    is( scalar(@ra) + scalar(@rb), scalar(@r), "and they do not overlap" );
    
    my @b = $T->fetch_records("/taxa/byref.json?base_name=$SUBTREE_1", "byref");
    my @ba = $T->fetch_records("/taxa/byref.json?base_name=$SUBTREE_1" .
			       "&taxa_created_before=2010&show=crmod", "taxa created before");
    my @bb = $T->fetch_records("/taxa/byref.json?base_name=$SUBTREE_1" .
			       "&taxa_created_after=2010&show=crmod", "taxa created after");
    
    # The dates apply to the names that taxa/list reports, not to the spelling shown for
    # each row.
    
    my @ta = $T->fetch_records("/taxa/list.json?base_name=$SUBTREE_1&taxa_created_before=2010",
			       "taxa/list created before");
    my @tb = $T->fetch_records("/taxa/list.json?base_name=$SUBTREE_1&taxa_created_after=2010",
			       "taxa/list created after");
    
    same_set_ok( [ field_values('tid', @ba) ], [ field_values('oid', @ta) ],
		 "taxa_created_before lists the taxa that taxa/list reports" );
    same_set_ok( [ field_values('tid', @bb) ], [ field_values('oid', @tb) ],
		 "taxa_created_after lists the taxa that taxa/list reports" );
    is( scalar(@ba) + scalar(@bb), scalar(@b), "together they make up the base" );
    
    # The same holds for taxa_modified_before and taxa_modified_after.
    
    foreach my $param ( 'taxa_modified_before', 'taxa_modified_after' )
    {
	my @bm = $T->fetch_records("/taxa/byref.json?base_name=$SUBTREE_1&$param=2015",
				   "byref $param");
	my @tm = $T->fetch_records("/taxa/list.json?base_name=$SUBTREE_1&$param=2015",
				   "taxa/list $param");
	
	same_set_ok( [ field_values('tid', @bm) ], [ field_values('oid', @tm) ],
		     "$param lists the taxa that taxa/list reports" );
    }
};


# Check a taxon with a very large number of occurrences, for which the list of references
# used to be held in a memory table that was too small.

subtest 'large taxon' => sub {
    
    my @r = $T->fetch_records("/taxa/refs.json?base_name=$LARGE_TAXON&ref_type=all&limit=10",
			      "large taxon");
    
    is( scalar(@r), 10, "found ten references for '$LARGE_TAXON'" );
};


# Check parameters that are required, or may not be used together.

subtest 'bad parameters' => sub {
    
    $T->fetch_nocheck("/taxa/refs.json?ref_author=smith", "no taxa");
    
    $T->ok_response_code('400', "a request without taxa gets a 400 response");
    $T->ok_error_like(qr{you must specify one of 'name', 'id', 'base_name'},
		      "a request without taxa gets an error");
    
    $T->fetch_nocheck("/taxa/byref.json?base_name=$SUBTREE_2&ref_id=1", "base_name and ref_id");
    
    $T->ok_response_code('400', "byref with base_name and ref_id gets a 400 response");
    $T->ok_error_like(qr{you may not specify more than one of 'base_name', 'ref_id'},
		      "byref with base_name and ref_id gets an error");
};


# Check that the editors of references are output, in JSON and in RIS. [Added by Claude
# under the guidance of Michael McClennen: the query called them 'r_editors' and the
# output block 'r_editor', so they were never output in JSON or text.]

subtest 'editors' => sub {
    
    my @r = $T->fetch_records("/taxa/refs.json?base_name=Felidae&ref_type=taxonomy", "json");
    
    ok( grep( { $_->{eds} } @r ), "json: some references have editors" );
    
    my $response = $T->fetch_url("/taxa/refs.ris?base_name=Felidae&ref_type=taxonomy", "ris");
    my $body = $response ? $response->decoded_content : '';
    
    ok( $body =~ /^A2  - /m, "ris: some references have editors" );
};

