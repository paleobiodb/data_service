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

use Test::More tests => 16;

use lib qw(lib ../lib t);

use Tester;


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

# The values of the field 'rtp' (ref_type) in JSON output, for each value of the
# parameter 'ref_type'. Each reference returned must have only these codes.

my %RTP_CODES = ( auth => 'A', var => 'A,V', class => 'C', ops => 'C,U',
		  taxonomy => 'A,C', occs => 'O', specs => 'S', colls => 'P' );

# Start by creating an instance of the Tester class, with which to conduct the
# following tests.

my $T = Tester->new({ prefix => 'data1.2' });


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
    
    # The default is 'all'. [The documentation says that it is 'taxonomy'.]
    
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
    
    my @s = $T->fetch_records("/specs/refs.json?base_name=$SUBTREE_1&pres=regular",
			      "specs/refs pres=regular");
    
    cmp_ok( scalar(@s), '>', 0, "specs/refs pres=regular found references" );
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
    
    # A bad value gets a 400 response.
    
    $T->fetch_nocheck("/taxa/refs.json?base_name=$SUBTREE_2&rel=foo", "bad rel");
    
    $T->ok_response_code('400', "bad rel gets a 400 response");
    $T->ok_error_like(qr{bad value 'foo' for 'rel'}, "bad rel gets an error");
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
