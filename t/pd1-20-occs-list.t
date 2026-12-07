# -*- mode: cperl -*-
#
# PBDB 1.1
# --------
#
# The purpose of this file is to test the operation /data1.1/occs/list, which now runs the
# data1.2 code (data1.1 rework). The output must keep the data1.1 form that the clients
# of data1.1 rely on, and the parameters must keep their data1.1 meaning.
#
# Added by Claude under the guidance of Michael McClennen.
#
# These tests run against the live data, so they compare data1.1 with data1.2 rather
# than checking exact values. Each subtest fetches everything it needs, and does not
# depend on the others.

use strict;

use Test::More tests => 10;

use lib qw(lib ../lib t);

use Tester;


# Use the following values in the tests. If these ever become unsuitable, they can be
# replaced with other values here.

my $COLL = 113371;			# a collection with many occurrences, including
					# new genera and species and some subgenera
my $GENUS = 'Canis';			# a genus with many occurrences
my $DOC_BASE = 'Cetacea';		# the documentation example: an order with many
my $DOC_INTERVAL = 'Miocene';		# occurrences in this interval, some of names
					# that are not valid
my $BUF_BASE = 'Felis';			# a genus with occurrences dated to long ranges
my $BUF_INTERVAL = 'Pliocene';		# an interval whose buffer bounds in the interval
my $BUF_EARLY = 23.04;			# buffer table are these,
my $BUF_LATE = 0;
my $BUF_EAG = 5.333;			# and whose own early age is this

# The call of the Mancos app, and the fields it gets.

my $MANCOS_SHOW = 'loc,time,phylo,coords,time,stratext,lithext,geo,entname,ref,crmod,ident';
my @MANCOS_FIELDS = qw(oid typ cid tna rnk tid mna mra mid oei eag lag rid cc2 sta gsc cxi
		       ein lin gnl gnn fml fmn odl odn cll cln phl phn lng lat sfm ldc lt1
		       lf1 env ath ent ref dcr dmd idt ids);

# The header of the documentation example in text.

my @DOC_HEADER = qw(occurrence_no record_type reid_no superceded collection_no taxon_name
		    taxon_rank taxon_no matched_name matched_rank matched_no early_interval
		    late_interval early_age late_age reference_no cc state county geogscale
		    early_age late_age cx_int_no early_int_no late_int_no);

# Start by creating instances of the Tester class, for data1.1 and data1.2.

my $T = Tester->new({ prefix => 'data1.1' });
my $T2 = Tester->new({ prefix => 'data1.2' });


# Check the call of the Mancos app. As in data1.1, 'eag' and 'lag' appear both as
# strings (from the basic block) and as numbers (from 'time'), and every other value is
# a string.

subtest 'mancos call' => sub {
    
    my $response = $T->fetch_url("/occs/list.json?coll_id=$COLL&show=$MANCOS_SHOW",
				 "response OK") || return;
    
    my $content = $response->content;
    $content =~ s/"elapsed_time":[0-9.e-]+,?//;
    
    ok( $content =~ /"eag":"[0-9.]+".*"eag":[0-9.]+/, "'eag' appears as a string and a number" );
    
    (my $other = $content) =~ s/"(eag|lag|pln|pla)":[0-9.]+//g;
    ok( $other !~ qr{ " : \s* -? [0-9] }xs, "every other value is a string" );
    
    my @r = $T->extract_records($response, "extract records");
    my @r2 = $T2->fetch_records("/occs/list.json?coll_id=$COLL&extids=no", "1.2");
    
    is( scalar(@r), scalar(@r2), "the same number of occurrences as data1.2" );
    
    foreach my $key ( @MANCOS_FIELDS )
    {
	ok( grep( { defined $_->{$key} && $_->{$key} ne '' } @r ), "field '$key'" );
    }
    
    ok( ! grep( { ref $_->{rid} ne 'ARRAY' } @r ), "'rid' is a list" );
};


# Check the identified name, which data1.1 builds from its parts with each qualifier after
# its part, and the subgenus.

subtest 'identified name' => sub {
    
    my @r = $T->fetch_records("/occs/list.json?coll_id=$COLL&show=ident,genus", "ident");
    
    my @bad = grep { $_->{tna} ne join(' ', grep { defined && $_ ne '' }
					   $_->{idt}, $_->{rst},
					   ($_->{idf} ? "($_->{idf}" . ($_->{rsf} ? " $_->{rsf}" : '') . ")"
					    : ()),
					   $_->{ids}, $_->{rss}) } @r;
    
    ok( @r && ! @bad, "the name is built from its parts" ) ||
	diag("    for example '$bad[0]{tna}'");
    ok( grep( { $_->{rst} } @r ), "including qualifiers of the genus" );
    ok( grep( { $_->{sgl} && $_->{sgn} } @r ), "and subgenera are given" );
};


# Check the matched taxon: the current spelling of the senior synonym of the identified
# taxon, as in data1.1, even for names that are not valid.

subtest 'matched taxon' => sub {
    
    my @r = $T->fetch_records("/occs/list.json?base_name=$DOC_BASE&interval=$DOC_INTERVAL",
			      "documentation example");
    
    my %tid = map { $_->{tid} => 1 } grep { $_->{tid} } @r;
    my @tids = (sort keys %tid)[0..39];
    
    my %senior;
    
    # Map each identified taxon to its senior synonym, through data1.2 taxa/list.
    
    foreach my $tid ( grep { $_ } @tids )
    {
	my ($s) = $T2->fetch_records("/taxa/list.json?taxon_id=$tid&rel=senior&extids=no",
				     "1.2 senior of $tid");
	$senior{$tid} = $s if $s;
    }
    
    my @checked = grep { $senior{$_->{tid}} } @r;
    my @bad = grep { $_->{mna} ne $senior{$_->{tid}}{nam} ||
		     $_->{mid} ne ($senior{$_->{tid}}{vid} || $senior{$_->{tid}}{oid}) } @checked;
    
    ok( @checked > 20, "some records were checked" );
    ok( ! @bad, "the matched taxon is the senior synonym" ) ||
	diag("    for example '$bad[0]{tna}': '$bad[0]{mna}' ($bad[0]{mid})");
};


# Check the time rule 'buffer', the data1.1 default, with an interval: the bounds come
# from the interval buffer table, as in data1.1.

subtest 'interval buffer' => sub {
    
    my @r = $T->fetch_records("/occs/list.json?base_name=$BUF_BASE&interval=$BUF_INTERVAL",
			      "buffer");
    
    ok( @r, "occurrences are found" ) || return;
    
    my @outside = grep { $_->{eag} > $BUF_EARLY || $_->{lag} < $BUF_LATE } @r;
    
    ok( ! @outside, "they lie within the bounds of the buffer table" );
    ok( grep( { $_->{eag} > $BUF_EAG + 5 } @r ),
	"including some that the default buffer of data1.2 would leave out" );
    
    my @r2 = $T->fetch_records("/occs/list.json?base_name=$BUF_BASE&interval=$BUF_INTERVAL" .
			       "&earlybuffer=1&latebuffer=1", "explicit buffers");
    
    ok( @r2 < @r, "explicit buffers override the table" );
};


# Check the parameters that select occurrences.

subtest 'selection' => sub {
    
    my @r = $T->fetch_records("/occs/list.json?id=915582,915583", "id");
    
    is( scalar(@r), 2, "id selects occurrences" );
    
    @r = $T->fetch_records("/occs/list.json?base_name=$GENUS&country=US&limit=50&show=loc",
			   "country");
    
    ok( @r && ! grep( { $_->{cc2} ne 'US' } @r ), "country selects by country code" );
    
    @r = $T->fetch_records("/occs/list.json?base_name=$GENUS&created_after=2015-01-01&limit=50" .
			   "&show=crmod", "created_after");
    
    ok( @r && ! grep( { $_->{dcr} lt '2015-01-01' } @r ), "created_after selects by date" );
    
    @r = $T->fetch_records("/occs/list.json?base_name=$GENUS&min_ma=2&max_ma=5", "min/max");
    
    ok( @r, "min_ma and max_ma select occurrences" );
    
    my $response = $T->fetch_nocheck("/occs/list.json?base_name=Xyzzyus", "unknown name");
    
    $T->ok_response_code('200', "an unknown name gets a 200 response");
    $T->ok_no_records($response, "with no records");
};


# Check the order, and the special parameters 'limit', 'offset' and 'count'.

subtest 'order and limits' => sub {
    
    my @r = $T->fetch_records("/occs/list.json?base_name=$BUF_BASE&order=earlyage&limit=30",
			      "earlyage");
    my @ages = map { $_->{eag} } @r;
    
    is_deeply( \@ages, [ sort { $b <=> $a } @ages ], "order=earlyage sorts oldest first" );
    
    @r = $T->fetch_records("/occs/list.json?base_name=$BUF_BASE&limit=30", "default order");
    my @ids = map { $_->{oid} } @r;
    
    is_deeply( \@ids, [ sort { $a <=> $b } @ids ], "the default order is by identifier" );
    
    my $response = $T->fetch_url("/occs/list.json?base_name=$BUF_BASE&order=plate&limit=5",
				 "order=plate: response OK");
    
    $T->ok_warning_like($response, qr{plate}, "order=plate gets a warning");
    
    my @first = $T->fetch_records("/occs/list.json?base_name=$BUF_BASE&count&limit=5", "count");
    my $found = $T->get_meta('last', 'records_found');
    my @next = $T->fetch_records("/occs/list.json?base_name=$BUF_BASE&limit=5&offset=5", "offset");
    
    is( scalar(@first), 5, "limit=5 gives five records" );
    cmp_ok( $found, '>', 5, "count gives the number found" );
    is( $next[0]{oid}, $ids[5], "offset=5 gives the sixth record" );
};


# Check the 'show' values, including two that failed in data1.1 ('paleoloc', 'attr') and
# values that data1.1 does not accept.

subtest 'show' => sub {
    
    my ($r) = $T->fetch_records("/occs/list.json?coll_id=$COLL&show=paleoloc&limit=1", "paleoloc");
    
    ok( $r->{pm1} && defined $r->{pln} && defined $r->{pla}, "show=paleoloc gives paleocoordinates" );
    
    $T->fetch_records("/occs/list.json?coll_id=$COLL&show=attr&limit=1", "attr");
    
    ($r) = $T->fetch_records("/occs/list.json?coll_id=$COLL&show=abund,strat&limit=1",
			     "abund,strat");
    
    ok( $r->{abu} && $r->{sfm}, "abund and strat give their fields" );
    
    my $response = $T->fetch_url("/occs/list.json?coll_id=$COLL&show=class,full&limit=1",
				 "unknown: response OK");
    
    $T->ok_warning_like($response, qr{class}, "show=class gets a warning");
};


# Check the pbdb vocabulary in JSON, as the R client package uses it.

subtest 'pbdb vocabulary' => sub {
    
    my @r = $T->fetch_records("/occs/list.json?interval=Miocene&limit=50&show=coords,loc" .
			      "&taxon_name=$GENUS&vocab=pbdb", "pbdb");
    
    ok( @r, "records are found" ) || return;
    
    foreach my $key ( qw(occurrence_no record_type collection_no taxon_name taxon_rank
			 matched_name early_interval early_age late_age reference_no lng lat
			 cc geogscale) )
    {
	ok( defined $r[0]{$key}, "the field '$key'" );
    }
    
    is( $r[0]{record_type}, 'occurrence', "the record type is 'occurrence'" );
};


# Check the text format of the documentation example.

subtest 'text' => sub {
    
    my $response = $T->fetch_url("/occs/list.txt?base_name=$DOC_BASE&interval=$DOC_INTERVAL" .
				 "&show=loc,time", "txt: response OK") || return;
    
    my ($header) = split /\r?\n/, $response->content;
    my @fields = map { s/"//gr } split /,/, $header;
    
    is_deeply( \@fields, \@DOC_HEADER, "the header has the data1.1 fields" );
};


# Check that a collection that is not found gives an empty result.

subtest 'not found' => sub {
    
    my $response = $T->fetch_nocheck("/occs/list.json?coll_id=999999999", "unknown collection");
    
    $T->ok_response_code('200', "an unknown collection gets a 200 response");
    $T->ok_no_records($response, "with no records");
};
