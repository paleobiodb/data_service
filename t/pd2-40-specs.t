# -*- mode: cperl -*-
#
# PBDB 1.2
# --------
#
# The purpose of this file is to test the operations /data1.2/specs/single, specs/list,
# specs/byref, specs/measurements, and specs/elements, which return fossil specimens,
# their measurements, and the specimen elements that can be recorded for each taxon. The
# references of specimens (specs/refs) are tested in pd2-12-taxa-refs.t.
#
# Added by Claude under the guidance of Michael McClennen.
#
# These tests run against the live data, so they check that the results are consistent
# with each other and with taxa/list and colls/list rather than checking exact counts.
# Each subtest fetches everything it needs, and does not depend on the others.

use strict;

use feature 'unicode_strings';
use feature 'fc';

use Test::More tests => 15;

use lib qw(lib ../lib t);

use Tester;


# Use the following taxa and other values in the tests. If these ever become unsuitable,
# they can be replaced with other values here.

my $FAMILY = 'Canidae';			# a family with many specimens
my $GROUP = 'Stegosauria';		# a group with measured specimens and junior synonyms
my $INTERVAL = 'Miocene';		# an interval in which many of $FAMILY occur
my $ELEMENT_TAXON = 'Canis';		# a taxon for which elements are defined

# For each output block, a field that it adds to at least one of the specimens of
# $FAMILY in JSON output.

my %BLOCK_FIELD = ( attr => 'att', class => 'fml', classext => 'fmn', genus => 'gnl',
		    ecospace => 'jev', taphonomy => 'jco', coll => 'cnm', coords => 'lat',
		    loc => 'cc2', paleoloc => 'pla', ages => 'agt', prot => 'ptd', strat => 'sfm',
		    stratext => 'scm', lith => 'lt1', lithext => 'la1', methods => 'cct',
		    env => 'env', geo => 'gcm', resgroup => 'rgp', ref => 'ref', refattr => 'aut',
		    ent => 'ati', entname => 'ath', crmod => 'dcr', abund => 'abu', full => 'jco' );

# Start by creating an instance of the Tester class, with which to conduct the
# following tests.

my $T = Tester->new({ prefix => 'data1.2' });

# Make sure that the test server is using the real session data, so that the names of
# people can be looked up. A test file run earlier may have left the test session data
# enabled. A server that is not in test mode always uses the real session data.

my $test_mode = $T->test_mode_nocheck('session_data', 'disable');

BAIL_OUT("could not deselect test session data")
    unless $test_mode || $T->has_error_like(qr{not in test mode});


# Return the identifiers of a list of records.

sub record_ids {
    
    return map { $_->{oid} } @_;
}


# Return the number in an identifier such as 'spm:1234'.

sub id_num {
    
    my ($id) = @_;
    
    return ($id // '') =~ /(\d+)/ ? $1 : undef;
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
			 " do not, for example '$bad[0]{oid}'" : "no records"));
}


# Check that a list of values is in order, ascending or descending.

sub ordered_ok {
    
    my ($values, $dir, $numeric, $message) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    my @wrong = grep {
	my $c = $numeric ? $values->[$_] - $values->[$_-1] : $values->[$_] cmp $values->[$_-1];
	$dir eq 'asc' ? $c < -1e-6 : $c > 1e-6 } 1..$#$values;
    
    ok( @$values > 1 && ! @wrong, $message ) ||
	diag("    out of order at position " . ($wrong[0] // '?'));
}


# Return the records fetched by the specified URL, allowing an empty result.

sub fetch_any {
    
    my ($url, $label) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    return $T->fetch_records($url, $label, { no_records_ok => 1 });
}


# Check the output formats. The text formats must give the same records, and the same
# values as JSON with the same vocabulary. With every block, no field may appear twice.

subtest 'formats' => sub {
    
    my $url = "specs/list.%s?base_name=$GROUP&show=coll,loc";
    
    my @txt = $T->fetch_records("/" . sprintf($url, 'txt'), "txt");
    
    return unless @txt;
    
    my @csv = $T->fetch_records("/" . sprintf($url, 'csv'), "csv");
    my @tsv = $T->fetch_records("/" . sprintf($url, 'tsv'), "tsv");
    my @json = $T->fetch_records("/" . sprintf($url, 'json') . "&vocab=pbdb", "json vocab=pbdb");
    
    is_deeply( \@csv, \@txt, "csv gives the same records as txt" );
    is_deeply( \@tsv, \@txt, "tsv gives the same records as txt" );
    
    # JSON leaves out empty fields, which the text formats include, and writes numbers
    # without trailing zeros.
    
    my $num = qr{^-?\d+[.]\d+$};
    
    my @txt_values = map { my $r = $_; +{ map { $_ => ($r->{$_} =~ $num ? $r->{$_} + 0 : $r->{$_}) }
					    grep { $r->{$_} ne '' } keys %$r } } @txt;
    
    foreach my $r ( @json )
    {
	s/\r/\\r/g, s/\n/\\n/g foreach values %$r;
	$_ = $_ + 0 foreach grep { $_ =~ $num } values %$r;
    }
    
    is_deeply( \@json, \@txt_values, "json vocab=pbdb gives the same values as txt" );
    
    my $all = join(',', sort keys %BLOCK_FIELD);
    my $response = $T->fetch_url("/specs/list.txt?base_name=$GROUP&show=$all&limit=1",
				 "every block");
    my ($header) = split /\r?\n/, ($response ? $response->decoded_content : '');
    my %count;
    $count{$_}++ foreach split /,/, ($header // '');
    my @twice = grep { $count{$_} > 1 } sort keys %count;
    
    ok( $header && ! @twice, "with every block, each field is given once" ) ||
	diag("    twice: @twice");
};


# Check specs/single and the selection of specimens by identifier, occurrence, and
# collection.

subtest 'single and list by identifier' => sub {
    
    my @list = $T->fetch_records("/specs/list.json?base_name=$GROUP&show=full", "list");
    
    return unless @list > 5;
    
    my @some = @list[0..4];
    my $ids = join(',', record_ids(@some));
    my $numeric = join(',', map { id_num($_->{oid}) } @some);
    
    my @r = $T->fetch_records("/specs/list.json?spec_id=$ids&show=full", "spec_id");
    
    is_deeply( \@r, \@some, "spec_id gives those specimens, with the same values" );
    
    my @n = $T->fetch_records("/specs/list.json?id=$numeric", "numeric id");
    
    is_deeply( [ record_ids(@n) ], [ record_ids(@some) ], "numeric identifiers give the same" );
    
    my ($single) = $T->fetch_records("/specs/single.json?id=$some[0]{oid}&show=full",
				     "specs/single");
    
    is_deeply( $single, $some[0], "specs/single gives the same values as specs/list" );
    
    my @with_occ = grep { $_->{qid} } @list;
    my $occs = join(',', map { $_->{qid} } @with_occ[0..2]);
    my $colls = join(',', map { $_->{cid} } @with_occ[0..2]);
    
    my @by_occ = $T->fetch_records("/specs/list.json?occ_id=$occs", "occ_id");
    my @by_coll = $T->fetch_records("/specs/list.json?coll_id=$colls", "coll_id");
    
    all_ok( \@by_occ, sub { $occs =~ /\b\Q$_[0]{qid}\E\b/ }, "occ_id gives specimens of those occurrences" );
    subset_ok( [ record_ids(grep { $_->{qid} && $occs =~ /\b\Q$_->{qid}\E\b/ } @list) ], [ record_ids(@by_occ) ],
	       "including all of them" );
    all_ok( \@by_coll, sub { $colls =~ /\b\Q$_[0]{cid}\E\b/ },
	    "coll_id gives specimens of those collections" );
    
    # A specimen with no occurrence is flagged 'N'.
    
    all_ok( [ grep { ! $_->{qid} } @list ], sub { ($_[0]{flg} // '') =~ /N/ },
	    "a specimen with no occurrence is flagged 'N'" );
};


# Check the taxonomic selection: the taxa of the specimens must be in the subtree, and
# the junior synonyms are selected unless 'immediate' is given.

subtest 'taxonomy' => sub {
    
    my @specs = $T->fetch_records("/specs/list.json?base_name=$GROUP", "base_name");
    my @taxa = $T->fetch_records("/taxa/list.json?base_name=$GROUP&variant=all", "taxa/list");
    
    return unless @specs && @taxa;
    
    my %in = map { $_->{oid} => 1 } @taxa;
    
    all_ok( \@specs, sub { $in{$_[0]{tid}} }, "every specimen's taxon is in the subtree" );
    
    my ($taxon) = $T->fetch_records("/taxa/single.json?name=$GROUP", "taxon");
    my @by_id = $T->fetch_records("/specs/list.json?base_id=$taxon->{oid}", "base_id");
    
    same_set_ok( [ record_ids(@by_id) ], [ record_ids(@specs) ], "base_id gives the same" );
    
    my @valid = $T->fetch_records("/specs/list.json?base_name=$GROUP&taxon_status=valid",
				  "taxon_status=valid");
    my @invalid = fetch_any("/specs/list.json?base_name=$GROUP&taxon_status=invalid",
			    "taxon_status=invalid");
    
    divides_ok( [ record_ids(@valid) ], [ record_ids(@invalid) ], [ record_ids(@specs) ],
		"taxon_status=valid and invalid make up all" );
    
    my @species = $T->fetch_records("/specs/list.json?base_name=$GROUP&idreso=species",
				    "idreso=species");
    
    all_ok( \@species, sub { ($_[0]{idn} // '') =~ /^\S+ \S+/ },
	    "idreso=species gives specimens identified to species" );
};


# Check 'spectype': the holotypes are some of the type specimens, which are some of all.

subtest 'spectype' => sub {
    
    my @all = $T->fetch_records("/specs/list.json?base_name=$FAMILY", "all");
    my @holo = $T->fetch_records("/specs/list.json?base_name=$FAMILY&spectype=holo", "holo");
    my @para = $T->fetch_records("/specs/list.json?base_name=$FAMILY&spectype=para", "para");
    
    return unless @all;
    
    all_ok( \@holo, sub { $_[0]{smt} eq 'holotype' }, "spectype=holo gives holotypes" );
    same_set_ok( [ record_ids(@holo) ], [ record_ids(grep { ($_->{smt} // '') eq 'holotype' } @all) ],
		 "all of them" );
    same_set_ok( [ record_ids(@para) ],
		 [ record_ids(grep { ($_->{smt} // '') =~ /holotype|paratype/ } @all) ],
		 "spectype=para gives the holotypes and paratypes" );
};


# Check that the collection parameters select specimens of the collections that
# colls/list selects with them.

subtest 'collection parameters' => sub {
    
    foreach my $params ( "cc=US", "interval=$INTERVAL", "envtype=terrestrial",
			 "lngmin=-120&lngmax=-100&latmin=30&latmax=50", "max_ma=10&min_ma=5" )
    {
	my @specs = $T->fetch_records("/specs/list.json?base_name=$FAMILY&$params", "specs $params");
	my @colls = $T->fetch_records("/colls/list.json?base_name=$FAMILY&$params", "colls $params");
	
	subset_ok( [ map { $_->{cid} } @specs ], [ record_ids(@colls) ],
		   "$params selects specimens of the collections colls/list selects" );
	all_ok( \@specs, sub { $_[0]{qid} }, "and only specimens with occurrences" );
    }
};


# Check the date and person filters on the specimen records, and those on the
# occurrence records.

subtest 'dates and people' => sub {
    
    my @all = $T->fetch_records("/specs/list.json?base_name=$FAMILY&show=ent,crmod", "all");
    
    return unless @all;
    
    my @ids = record_ids(@all);
    
    foreach my $f ( [ 'specs_created_before=2015', 'specs_created_after=2015' ],
		    [ 'specs_modified_before=2018', 'specs_modified_after=2018' ] )
    {
	my ($before, $after) = @$f;
	
	my @b = fetch_any("/specs/list.json?base_name=$FAMILY&$before", $before);
	my @a = fetch_any("/specs/list.json?base_name=$FAMILY&$after", $after);
	
	divides_ok( [ record_ids(@b) ], [ record_ids(@a) ], \@ids, "$before and $after make up all" );
    }
    
    my %count;
    $count{$_->{ati}}++ foreach grep { $_->{ati} } @all;
    my ($person) = sort { $count{$b} <=> $count{$a} } keys %count;
    
    ok( $person, "found a person who authorized some of the specimens" ) || return;
    
    my @auth = fetch_any("/specs/list.json?base_name=$FAMILY&specs_authorized_by=$person",
			 "specs_authorized_by");
    my @ent = fetch_any("/specs/list.json?base_name=$FAMILY&specs_entered_by=$person",
			"specs_entered_by");
    
    same_set_ok( [ record_ids(@auth) ], [ record_ids(grep { $_->{ati} eq $person } @all) ],
		 "specs_authorized_by gives the specimens authorized by that person" );
    same_set_ok( [ record_ids(@ent) ], [ record_ids(grep { $_->{eni} eq $person } @all) ],
		 "specs_entered_by gives the specimens entered by that person" );
    
    my @occs = fetch_any("/occs/list.json?base_name=$FAMILY&occs_created_after=2015",
			 "occs created after");
    my @specs = fetch_any("/specs/list.json?base_name=$FAMILY&occs_created_after=2015",
			  "specs occs_created_after");
    my %occ = map { $_->{oid} => 1 } @occs;
    
    same_set_ok( [ record_ids(@specs) ], [ record_ids(grep { $_->{qid} && $occ{$_->{qid}} } @all) ],
		 "occs_created_after gives the specimens of the occurrences occs/list selects" );
};


# Check the output blocks. With each block, the same specimens must be returned, and the
# block must add its fields.

subtest 'output blocks' => sub {
    
    my @base = $T->fetch_records("/specs/list.json?base_name=$FAMILY", "base");
    
    return unless @base;
    
    my @ids = record_ids(@base);
    
    foreach my $block ( sort keys %BLOCK_FIELD )
    {
	my $field = $BLOCK_FIELD{$block};
	
	my @r = $T->fetch_records("/specs/list.json?base_name=$FAMILY&show=$block", "show=$block");
	
	same_set_ok( [ record_ids(@r) ], \@ids, "show=$block gives the same specimens" );
	ok( grep( { defined $_->{$field} && $_->{$field} ne '' } @r ),
	    "show=$block adds the field '$field'" );
    }
    
    my @acc = $T->fetch_records("/specs/list.json?base_name=$FAMILY&show=acconly", "acconly");
    
    ok( ! grep( { $_->{idn} || $_->{tdf} } @acc ), "show=acconly leaves out the identified names" );
};


# Check the parameter 'order'. 'hierarchy' and 'reso' got a 500 response when the table
# of accepted taxa was joined, and 'identification' always did.

subtest 'order' => sub {
    
    my %ORDER = ( id => [ sub { id_num($_[0]{oid}) }, 1, 'asc' ],
		  max_ma => [ sub { $_[0]{eag} }, 1, 'desc' ],
		  min_ma => [ sub { $_[0]{lag} }, 1, 'desc' ],
		  created => [ sub { $_[0]{dcr} }, 0, 'desc' ],
		  identification => [ sub { fc($_[0]{idn} // $_[0]{tna} // '') }, 0, 'asc' ] );
    
    foreach my $order ( sort keys %ORDER )
    {
	my ($key, $numeric, $default) = @{$ORDER{$order}};
	
	foreach my $suffix ( '', '.asc', '.desc' )
	{
	    my $dir = $suffix ? substr($suffix, 1) : $default;
	    
	    my @r = $T->fetch_records("/specs/list.json?base_name=$FAMILY&order=$order$suffix" .
				      "&show=crmod", "order=$order$suffix");
	    
	    my @values = grep { defined && $_ ne '' } map { $key->($_) } @r;
	    
	    ordered_ok( \@values, $dir, $numeric, "order=$order$suffix gives the specimens in $dir order" );
	}
    }
    
    foreach my $order ( 'hierarchy', 'hierarchy.desc', 'reso', 'reso.desc' )
    {
	my @r = $T->fetch_records("/specs/list.json?base_name=$GROUP&taxon_status=junior" .
				  "&order=$order", "order=$order with junior synonyms");
	my @all = $T->fetch_records("/specs/list.json?base_name=$GROUP&order=$order",
				    "order=$order");
	
	ok( @r && @all, "order=$order gives specimens" );
    }
    
    my @reso = $T->fetch_records("/specs/list.json?base_name=$GROUP&order=reso", "order=reso");
    
    ordered_ok( [ map { $_->{rnk} } @reso ], 'asc', 1, "order=reso orders by rank, lowest first" );
};


# Check all_records, limit, offset, and rowcount.

subtest 'all_records, limit, offset, count' => sub {
    
    my @r = $T->fetch_records("/specs/list.json?all_records&limit=20&rowcount", "all_records");
    
    is( scalar(@r), 20, "limit=20 gives 20 specimens" );
    cmp_ok( $T->get_meta('last', 'records_found'), '>', 50000, "rowcount reports the number" );
    
    my @o = $T->fetch_records("/specs/list.json?all_records&limit=10&offset=10", "offset");
    
    is_deeply( [ record_ids(@o) ], [ record_ids(@r[10..19]) ], "offset skips the first specimens" );
    
    my @all = $T->fetch_records("/specs/list.json?base_name=$FAMILY", "base all");
    
    $T->fetch_records("/specs/list.json?base_name=$FAMILY&rowcount&limit=5", "base rowcount");
    
    is( $T->get_meta('last', 'records_found'), scalar(@all),
	"rowcount gives the number of specimens selected" );
};


# Check specs/byref. It must give the same specimens as specs/list, grouped by reference,
# and the reference filters must select by the reference. 'refs_' parameters got a 500
# response.

subtest 'specs/byref' => sub {
    
    my @list = $T->fetch_records("/specs/list.json?base_name=$FAMILY", "specs/list");
    my @byref = $T->fetch_records("/specs/byref.json?base_name=$FAMILY&show=refattr,crmod",
				  "specs/byref");
    
    return unless @list && @byref;
    
    same_set_ok( [ record_ids(@byref) ], [ record_ids(@list) ],
		 "specs/byref gives the same specimens as specs/list" );
    
    my @wrong = grep { id_num($byref[$_]{rid}) < id_num($byref[$_-1]{rid}) ||
			   id_num($byref[$_]{rid}) == id_num($byref[$_-1]{rid}) &&
			   id_num($byref[$_]{oid}) < id_num($byref[$_-1]{oid}) } 1..$#byref;
    
    ok( ! @wrong, "they are ordered by reference, then by identifier" ) ||
	diag("    out of order at '$byref[$wrong[0]]{oid}'");
    
    my @refs = $T->fetch_records("/specs/refs.json?base_name=$FAMILY&refs_created_after=2012",
				 "specs/refs created after");
    my @created = fetch_any("/specs/byref.json?base_name=$FAMILY&refs_created_after=2012",
			    "refs_created_after");
    
    my %ref = map { $_->{oid} => 1 } @refs;
    
    same_set_ok( [ record_ids(@created) ], [ record_ids(grep { $ref{$_->{rid}} } @byref) ],
		 "refs_created_after gives the specimens of the references specs/refs gives" );
    
    my ($author) = map { /^([^\s,]+)/ } grep { $_ } map { $_->{aut} } @byref;
    
    my @author_refs = $T->fetch_records("/specs/refs.json?base_name=$FAMILY&ref_author=$author",
					"specs/refs ref_author");
    my @by_author = $T->fetch_records("/specs/byref.json?base_name=$FAMILY&ref_author=$author",
				      "ref_author");
    my %author_ref = map { $_->{oid} => 1 } @author_refs;
    
    same_set_ok( [ record_ids(@by_author) ], [ record_ids(grep { $author_ref{$_->{rid}} } @byref) ],
		 "ref_author gives the specimens of the references specs/refs gives" );
};


# Check specs/measurements. The measurements must be those of the specimens specs/list
# selects, and the block 'spec' must give the specimen's values.

subtest 'specs/measurements' => sub {
    
    my @specs = $T->fetch_records("/specs/list.json?base_name=$GROUP", "specs/list");
    my @meas = $T->fetch_records("/specs/measurements.json?base_name=$GROUP&show=spec",
				 "specs/measurements");
    
    return unless @specs && @meas;
    
    my %spec = map { $_->{oid} => $_ } @specs;
    
    subset_ok( [ map { $_->{sid} } @meas ], [ keys %spec ],
	       "the measurements are of specimens specs/list selects" );
    all_ok( \@meas, sub { $_[0]{mty} && defined $_[0]{mva} }, "each has a type and a value" );
    all_ok( \@meas, sub { my $s = $spec{$_[0]{sid}};
			  $s && ($_[0]{smp} // '') eq ($s->{smp} // '') &&
			      ($_[0]{tna} // '') eq ($s->{tna} // '') },
	    "the block 'spec' gives the part and taxon of the specimen" );
    
    my $sid = $meas[0]{sid};
    my @one = $T->fetch_records("/specs/measurements.json?spec_id=$sid", "spec_id");
    
    same_set_ok( [ record_ids(@one) ], [ record_ids(grep { $_->{sid} eq $sid } @meas) ],
		 "spec_id gives the measurements of that specimen" );
    
    $T->fetch_records("/specs/measurements.json?base_name=$GROUP&rowcount&limit=1", "rowcount");
    
    is( $T->get_meta('last', 'records_found'), scalar(@meas),
	"rowcount gives the number of measurements" );
};


# Check specs/elements. The elements of a taxon include those of the taxa above it, the
# orders work, and 'name_re' selects by name. A bad expression got a 500 response, and
# 'rowcount' gave the number of records returned rather than the number found.

subtest 'specs/elements' => sub {
    
    my @elts = $T->fetch_records("/specs/elements.json?taxon_name=$ELEMENT_TAXON&show=seq",
				 "taxon_name");
    
    return unless @elts;
    
    my ($taxon) = $T->fetch_records("/taxa/single.json?name=$ELEMENT_TAXON&show=seq", "taxon");
    
    all_ok( \@elts, sub { $_[0]{lsq} <= $taxon->{lsq} && $_[0]{rsq} >= $taxon->{lsq} },
	    "every element is defined for the taxon or a taxon above it" );
    
    my @by_id = $T->fetch_records("/specs/elements.json?taxon_id=$taxon->{oid}", "taxon_id");
    
    is_deeply( [ record_ids(@by_id) ], [ record_ids(@elts) ], "taxon_id gives the same" );
    ordered_ok( [ map { fc $_->{nam} } @elts ], 'asc', 0, "the default order is by name" );
    
    my @desc = $T->fetch_records("/specs/elements.json?taxon_name=$ELEMENT_TAXON&order=name.desc",
				 "name.desc");
    
    ordered_ok( [ map { fc $_->{nam} } @desc ], 'desc', 0, "order=name.desc reverses it" );
    
    my @h = $T->fetch_records("/specs/elements.json?taxon_name=$ELEMENT_TAXON&order=hierarchy" .
			      "&show=seq", "hierarchy");
    
    ordered_ok( [ map { $_->{lsq} } @h ], 'asc', 1, "order=hierarchy gives the higher taxa first" );
    
    my @re = $T->fetch_records("/specs/elements.json?taxon_name=$ELEMENT_TAXON&name_re=^c",
			       "name_re");
    
    subset_ok( [ record_ids(grep { $_->{nam} =~ /^c/i } @elts) ], [ record_ids(@re) ],
	       "name_re selects the elements whose name matches" );
    
    my @limited = $T->fetch_records("/specs/elements.json?all_records&limit=3&rowcount",
				    "rowcount");
    
    is( scalar(@limited), 3, "limit=3 gives 3 elements" );
    cmp_ok( $T->get_meta('last', 'records_found'), '>', 100,
	    "rowcount gives the number of elements found" );
    
    $T->fetch_nocheck("/specs/elements.json?all_records&name_re=(", "bad name_re");
    
    $T->ok_response_code('400', "a bad regular expression gets a 400 response");
    $T->ok_error_like(qr{name_re}, "and the proper error");
    
    $T->fetch_nocheck("/specs/elements.json?taxon_name=Foobarbazia", "unknown taxon");
    
    $T->ok_response_code('404', "an unknown taxon gets a 404 response");
};


# Check the errors for bad parameters.

subtest 'bad parameters' => sub {
    
    my @cases = ( [ "specs/list.json?base_name=$FAMILY&foo=bar", '400', qr{parameter 'foo'}i,
		    "unknown parameter" ],
		  [ "specs/list.json?show=loc", '400', qr{must specify}i, "no selector" ],
		  [ "specs/list.json?base_name=$FAMILY&order=foo", '400', qr{order}i, "bad order" ],
		  [ "specs/list.json?base_name=$FAMILY&spectype=foo", '400', qr{spectype}i,
		    "bad spectype" ],
		  [ "specs/single.json", '400', qr{identifier|id}i, "no identifier" ],
		  [ "specs/single.json?id=999999999", '404', undef, "unknown specimen" ],
		  [ "specs/elements.json", '400', qr{must specify}i, "elements with no selector" ] );
    
    foreach my $c ( @cases )
    {
	my ($url, $code, $error, $label) = @$c;
	
	$T->fetch_nocheck("/$url", $label);
	
	$T->ok_response_code($code, "$label gets a $code response");
	$T->ok_error_like($error, "$label gets the proper error") if $error;
    }
};


# Check that a selection with no specimens gives none, rather than an error.

subtest 'empty result' => sub {
    
    my @r = fetch_any("/specs/list.json?base_name=$FAMILY&max_ma=0.0001&min_ma=0", "empty");
    
    is( scalar(@r), 0, "a selection with no specimens gives none" );
    $T->ok_response_code('200', "and a 200 response");
};
