# -*- mode: cperl -*-
#
# PBDB 1.2
# --------
#
# The purpose of this file is to test the operations /data1.2/occs/taxa, occs/diversity,
# and occs/quickdiv, which summarize the taxa of a set of occurrences: as a taxonomic
# tree with the number of occurrences of each taxon, and as the number of distinct taxa
# and occurrences in each time interval.
#
# Added by Claude under the guidance of Michael McClennen.
#
# These tests run against the live data, so they check that the results are consistent
# with occs/list rather than checking exact counts. Each subtest fetches everything it
# needs, and does not depend on the others.

use strict;

use Test::More tests => 9;

use List::Util qw(sum);
use JSON qw(decode_json);

use lib qw(lib ../lib t);

use Tester;


# Use the following taxa and other values in the tests. If these ever become unsuitable,
# they can be replaced with other values here.

my $FAMILY = 'Canidae';			# a family with many genera and species
my $INTERVAL = 'Miocene';		# an interval in which many of $FAMILY occur
my $PLACEHOLDER_TAXON = 'Stegosauria';	# a group with genera not assigned to a family
my @EPOCHS = ('Oligocene', 'Miocene', 'Pliocene');	# epochs in which $FAMILY occur

# Start by creating an instance of the Tester class, with which to conduct the
# following tests.

my $T = Tester->new({ prefix => 'data1.2' });


# Return the records fetched by the specified URL, allowing an empty result.

sub fetch_any {
    
    my ($url, $label) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    return $T->fetch_records($url, $label, { no_records_ok => 1 });
}


# Check that every record satisfies the specified condition. If not, report how many do
# not, and the first one.

sub all_ok {
    
    my ($records, $condition, $message) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    my @bad = grep { ! $condition->($_) } @$records;
    
    ok( @$records && ! @bad, $message ) ||
	diag("    " . (@$records ? scalar(@bad) . " of " . scalar(@$records) .
			 " do not, for example '" . ($bad[0]{nam} // $bad[0]{oid}) . "'"
			 : "no records"));
}


# Return a hash giving the number of occurrences in the subtree of each taxon of an
# occs/taxa result, counted from the occurrences of an occs/list result. Each occurrence
# is counted at its taxon and every taxon above it in the tree.

sub subtree_counts {
    
    my ($taxa, $occs) = @_;
    
    my %parent = map { $_->{oid} => $_->{par} } @$taxa;
    my %count;
    
    foreach my $occ ( @$occs )
    {
	my $id = $occ->{tid};
	my %seen;
	
	while ( $id && exists $parent{$id} && ! $seen{$id}++ )
	{
	    $count{$id}++;
	    $id = $parent{$id};
	}
    }
    
    return %count;
}


# Check that the number of occurrences of each taxon in the tree is the number of the
# occurrences occs/list selects in its subtree. A genus counted the occurrences of its
# species twice, as did every taxon above it.

subtest 'occs/taxa counts' => sub {
    
    foreach my $params ( "base_name=$FAMILY&interval=$INTERVAL", "base_name=$FAMILY",
			 "base_name=$FAMILY&extant=no", "base_name=$FAMILY&idreso=genus" )
    {
	my @taxa = $T->fetch_records("/occs/taxa.json?$params", "occs/taxa $params");
	my @occs = $T->fetch_records("/occs/list.json?$params", "occs/list $params");
	
	next unless @taxa && @occs;
	
	my ($root) = grep { $_->{nam} eq $FAMILY } @taxa;
	
	is( $root->{noc}, scalar(@occs), "$params: the base taxon has every occurrence" );
	
	# Occurrences of subspecies are counted at their species, which are the lowest
	# taxa in the tree. The test counts only the occurrences whose taxon is in it.
	
	my %count = subtree_counts(\@taxa, \@occs);
	my %listed = map { $_->{oid} => 1 } @taxa;
	my %below = map { $_->{par} => 1 } grep { $_->{rnk} == 3 } @taxa;
	my @unlisted = grep { ! $listed{$_->{tid}} } @occs;
	
	all_ok( [ grep { $_->{rnk} > 3 && ! @unlisted } @taxa ],
		sub { $_[0]{noc} == ($count{$_[0]{oid}} // 0) },
		"$params: each taxon has the occurrences of its subtree" ) if ! @unlisted;
	all_ok( [ grep { $_->{rnk} == 5 } @taxa ],
		sub { $_[0]{noc} >= sum(0, map { $_->{noc} } grep { ($_->{par} // '') eq $_[0]{oid} }
					@taxa) },
		"$params: no genus has fewer occurrences than its species together" );
    }
};


# Check that the rows of the tree for parts of the hierarchy that are not entered have a
# name. They had none.

subtest 'occs/taxa placeholders' => sub {
    
    my @taxa = $T->fetch_records("/occs/taxa.json?base_name=$PLACEHOLDER_TAXON",
				 "placeholders");
    
    my @placeholders = grep { $_->{oid} =~ /^txn:N[A-Z]\d/ } @taxa;
    
    ok( @placeholders, "the tree has rows for taxa that are not entered" ) || return;
    all_ok( \@placeholders, sub { $_[0]{nam} =~ /^NO_[A-Z]+_SPECIFIED$/ },
	    "each has a name such as NO_FAMILY_SPECIFIED" );
};


# Check the parameters that select occurrences or taxa. 'taxon_status' selects the
# occurrences as for occs/list; with 'junior' or 'invalid', no taxa were returned.

subtest 'occs/taxa parameters' => sub {
    
    foreach my $status ( 'junior', 'accepted' )
    {
	my @occs = fetch_any("/occs/list.json?base_name=$FAMILY&taxon_status=$status",
			     "occs/list $status");
	my @taxa = fetch_any("/occs/taxa.json?base_name=$FAMILY&taxon_status=$status",
			     "occs/taxa $status");
	my ($root) = grep { $_->{nam} eq $FAMILY } @taxa;
	
	is( $root && $root->{noc}, scalar(@occs),
	    "taxon_status=$status gives the tree of the occurrences occs/list selects" );
    }
    
    my @genera = $T->fetch_records("/occs/taxa.json?base_name=$FAMILY&rank=genus", "rank=genus");
    
    all_ok( \@genera, sub { $_[0]{rnk} == 5 }, "rank=genus gives only genera" );
    
    my @depth = $T->fetch_records("/occs/taxa.json?base_name=$FAMILY&depth=1", "depth=1");
    my ($root) = grep { $_->{nam} eq $FAMILY } @depth;
    
    all_ok( [ grep { $_ ne $root } @depth ], sub { $_[0]{par} eq $root->{oid} },
	    "depth=1 gives the base taxon and its children" );
    
    my @app = $T->fetch_records("/occs/taxa.json?base_name=$FAMILY&interval=$INTERVAL" .
				"&show=occapp", "show=occapp");
    
    all_ok( \@app, sub { $_[0]{foa} >= $_[0]{fpa} && $_[0]{fpa} >= $_[0]{lpa} &&
			     $_[0]{foa} >= $_[0]{loa} && $_[0]{loa} >= $_[0]{lpa} },
	    "show=occapp gives the age ranges of the first and last occurrences" );
};


# Check occs/taxa without a base taxon. The tree is built from the classification of
# each occurrence. The taxa that are not placed in the hierarchy are listed after it, in
# order of name, so that the phyla and these taxa together have every occurrence whose
# taxon is in the database. The occurrences of these taxa were skipped.

subtest 'occs/taxa without a base taxon' => sub {
    
    foreach my $params ( "cc=FR&interval=Eocene", "cc=NZ&interval=Miocene" )
    {
	my @taxa = $T->fetch_records("/occs/taxa.json?$params", "occs/taxa $params");
	my @occs = grep { $_->{tid} } $T->fetch_records("/occs/list.json?$params",
						       "occs/list $params");
	
	next unless @taxa && @occs;
	
	# The phyla, including the placeholder for an unknown phylum, are the roots of the
	# tree. The other records whose parent is not listed are the unclassified taxa.
	
	my %listed = map { $_->{oid} => 1 } @taxa;
	my @phyla = grep { $_->{rnk} == 20 } @taxa;
	my @unclassified = grep { $_->{rnk} != 20 && ! ($_->{par} && $listed{$_->{par}}) &&
				      ! ($_->{ctn} && $listed{$_->{ctn}}) } @taxa;
	
	ok( @phyla, "$params: the tree has phyla" );
	ok( @unclassified, "$params: and taxa that are not placed in it" );
	is( sum(0, map { $_->{noc} } @phyla, @unclassified), scalar(@occs),
	    "$params: together they have every occurrence" );
	
	my ($first) = grep { $taxa[$_] eq $unclassified[0] } 0..$#taxa;
	
	ok( ! grep( { $_->{rnk} == 20 } @taxa[$first..$#taxa] ),
	    "$params: the unclassified taxa come after the tree" );
	is_deeply( [ map { $_->{nam} } @unclassified ], [ sort map { $_->{nam} } @unclassified ],
		   "$params: in order of name" );
	
	my $response = $T->fetch_url("/occs/taxa.json?$params&datainfo&limit=1", "datainfo");
	my $summary = $response && eval { decode_json($response->content)->{summary} };
	
	is( ref $summary && $summary->{mtx}, sum(0, map { $_->{noc} } @unclassified),
	    "$params: the summary gives the number of their occurrences" );
    }
};


# Check occs/diversity. In each epoch, the number of genera and species and the number
# of occurrences must be those of the occurrences occs/list selects in it.

subtest 'occs/diversity' => sub {
    
    my %div;
    
    foreach my $count ( 'genera', 'species' )
    {
	my @r = $T->fetch_records("/occs/diversity.json?base_name=$FAMILY&count=$count" .
				  "&time_reso=epoch", "count=$count");
	$div{$count} = { map { $_->{nam} => $_ } @r };
    }
    
    foreach my $epoch ( @EPOCHS )
    {
	my @occs = $T->fetch_records("/occs/list.json?base_name=$FAMILY&interval=$epoch" .
				     "&show=genus,class", "occs/list $epoch");
	my %genera = map { $_->{gnl} => 1 } grep { $_->{gnl} } @occs;
	my %species = map { join(' ', (split / /, $_->{tna})[0,1]) => 1 }
	    grep { $_->{rnk} <= 3 } @occs;
	
	is( $div{genera}{$epoch}{noc}, scalar(@occs), "$epoch: the number of occurrences" );
	is( $div{genera}{$epoch}{dsb}, scalar(keys %genera), "$epoch: the number of genera" );
	is( $div{species}{$epoch}{dsb}, scalar(keys %species), "$epoch: the number of species" );
    }
    
    my %rule;
    
    foreach my $rule ( qw(contain major overlap) )
    {
	my @r = $T->fetch_records("/occs/diversity.json?base_name=$FAMILY&time_reso=epoch" .
				  "&timerule=$rule", "timerule=$rule");
	$rule{$rule} = { map { $_->{nam} => $_->{noc} } @r };
    }
    
    ok( ! grep( { ($rule{contain}{$_} // 0) > $rule{major}{$_} } keys %{$rule{major}} ),
	"timerule=contain counts no more occurrences than major" );
    ok( ! grep( { $rule{major}{$_} > ($rule{overlap}{$_} // 0) } keys %{$rule{major}} ),
	"timerule=overlap counts no fewer than major" );
};


# Check occs/quickdiv. It must give the same counts as occs/diversity. The number of
# occurrences left out those not identified to the counted rank, and the time rule was
# ignored.

subtest 'occs/quickdiv' => sub {
    
    foreach my $count ( 'genera', 'families', 'orders' )
    {
	foreach my $params ( "base_name=$FAMILY&time_reso=epoch", "base_name=Dinosauria&time_reso=period" )
	{
	    my @quick = $T->fetch_records("/occs/quickdiv.json?$params&count=$count",
					  "quickdiv $params $count");
	    my @div = $T->fetch_records("/occs/diversity.json?$params&count=$count",
					"diversity $params $count");
	    
	    is_deeply( [ map { "$_->{nam} $_->{dsb} $_->{noc}" } @quick ],
		       [ map { "$_->{nam} $_->{dsb} $_->{noc}" } @div ],
		       "$params count=$count: the same as occs/diversity" );
	}
    }
    
    my @contain = $T->fetch_records("/occs/quickdiv.json?base_name=$FAMILY&time_reso=epoch" .
				    "&timerule=contain", "quickdiv contain");
    my @div = $T->fetch_records("/occs/diversity.json?base_name=$FAMILY&time_reso=epoch" .
				"&timerule=contain", "diversity contain");
    
    is_deeply( [ map { "$_->{nam} $_->{noc}" } @contain ], [ map { "$_->{nam} $_->{noc}" } @div ],
	       "timerule=contain gives the same as occs/diversity" );
    
    # The ages are written without trailing zeros, as for occs/diversity.
    
    my $response = $T->fetch_url("/occs/quickdiv.txt?base_name=$FAMILY&time_reso=epoch",
				 "quickdiv txt");
    my $body = $response ? $response->decoded_content : '';
    
    unlike( $body, qr{\d[.]\d*0"}, "the ages have no trailing zeros" );
    
    # The value of 'loc' was put into the query unquoted, so that a valid geometry got a
    # 500 response, and a value beginning like one could change the query. [Added by
    # Claude under the guidance of Michael McClennen]
    
    my $box = "lngmin=-130&lngmax=-60&latmin=20&latmax=55";
    my $loc = "POLYGON((-130 20,-60 20,-60 55,-130 55,-130 20))";
    
    my @by_box = $T->fetch_records("/occs/quickdiv.json?base_name=$FAMILY&$box", "quickdiv box");
    my @by_loc = $T->fetch_records("/occs/quickdiv.json?base_name=$FAMILY&loc=$loc", "quickdiv loc");
    
    ok( @by_loc, "loc gives a result" );
    is_deeply( [ map { "$_->{nam} $_->{noc}" } @by_loc ], [ map { "$_->{nam} $_->{noc}" } @by_box ],
	       "loc gives the same counts as the equivalent bounding box" );
    
    $T->fetch_nocheck("/occs/quickdiv.json?base_name=$FAMILY&loc=x%27", "quickdiv bad loc");
    $T->ok_response_code('400', "a value of 'loc' that is not a geometry gets a 400 response");
    
    my @quoted = fetch_any("/occs/quickdiv.json?base_name=$FAMILY&loc=POLYGON((0 0%27)",
			   "quickdiv loc with a quote");
    
    $T->ok_response_code('200', "a value with a quote is quoted, and selects nothing");
};


# Check that the summaries give nothing for a selection with no occurrences, rather than
# an error.

subtest 'empty result' => sub {
    
    foreach my $op ( 'occs/taxa', 'occs/diversity', 'occs/quickdiv' )
    {
	my @r = fetch_any("/$op.json?base_name=$FAMILY&max_ma=0.0001&min_ma=0", "$op empty");
	
	is( scalar(@r), 0, "$op gives nothing for a selection with no occurrences" );
	$T->ok_response_code('200', "and a 200 response");
    }
};


# Check the errors for bad parameters.

subtest 'bad parameters' => sub {
    
    my @cases = ( [ "occs/taxa.json", '400', qr{must specify}i, "occs/taxa with no selector" ],
		  [ "occs/taxa.json?base_name=$FAMILY&foo=bar", '400', qr{parameter 'foo'}i,
		    "unknown parameter" ],
		  [ "occs/taxa.json?cc=FR&depth=1", '400', qr{depth}i, "depth with no base taxon" ],
		  [ "occs/diversity.json?base_name=$FAMILY&count=foo", '400', qr{count}i,
		    "bad count" ],
		  [ "occs/diversity.json?base_name=$FAMILY&time_reso=foo", '400', qr{time_reso}i,
		    "bad time_reso" ],
		  [ "occs/quickdiv.json?base_name=$FAMILY&count=foo", '400', qr{count}i,
		    "quickdiv bad count" ] );
    
    foreach my $c ( @cases )
    {
	my ($url, $code, $error, $label) = @$c;
	
	$T->fetch_nocheck("/$url", $label);
	
	$T->ok_response_code($code, "$label gets a $code response");
	$T->ok_error_like($error, "$label gets the proper error") if $error;
    }
};


# Check that the counts of occs/taxa do not depend on the output format.

subtest 'formats' => sub {
    
    my @json = $T->fetch_records("/occs/taxa.json?base_name=$FAMILY&interval=$INTERVAL&vocab=pbdb",
				 "json");
    my @txt = $T->fetch_records("/occs/taxa.txt?base_name=$FAMILY&interval=$INTERVAL", "txt");
    
    is_deeply( [ map { "$_->{taxon_name} $_->{n_occs}" } @txt ],
	       [ map { "$_->{taxon_name} $_->{n_occs}" } @json ],
	       "txt gives the same taxa and counts as json" );
};
