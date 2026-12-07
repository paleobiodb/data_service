# -*- mode: cperl -*-
#
# PBDB 1.1
# --------
#
# The purpose of this file is to test the operations /data1.1/intervals/*, scales/*,
# strata/*, people/*, refs/* and config, which now run the data1.2 code (data1.1
# rework), and the data1.1 documentation.
#
# Added by Claude under the guidance of Michael McClennen.
#
# These tests run against the live data, so they compare data1.1 with data1.2 rather
# than checking exact values. Each subtest fetches everything it needs, and does not
# depend on the others.

use strict;

use Test::More tests => 8;

use lib qw(lib ../lib t);

use Tester;


# Use the following values in the tests. If these ever become unsuitable, they can be
# replaced with other values here.

my $BOX = "latmin=30&latmax=50&lngmin=-120&lngmax=-80";
my $FORMATION = 'Morrison';		# a formation with many collections
my $PERSON = 18;			# a person
my $REF = 38149;			# a reference
my $AUTHOR = 'Tedford';			# an author of many references

# The levels of timescale 1, by interval type.

my %LEVEL = ( eon => 1, era => 2, period => 3, epoch => 4, age => 5 );

# Start by creating instances of the Tester class, for data1.1 and data1.2.

my $T = Tester->new({ prefix => 'data1.1' });
my $T2 = Tester->new({ prefix => 'data1.2' });


# Check intervals/list and intervals/single: the same intervals as data1.2, the level of
# each interval of timescale 1 from its type, ages with five decimals, and the order.

subtest 'intervals' => sub {
    
    my @r = $T->fetch_records("/intervals/list.json?scale_id=1", "list");
    my @r2 = $T2->fetch_records("/intervals/list.json?scale_id=1&extids=no", "1.2 list");
    
    my %type = map { $_->{oid} => $_->{itp} } @r2;
    
    is_deeply( [ sort map { $_->{oid} } @r ], [ sort keys %type ], "the same intervals as data1.2" );
    
    my @bad = grep { $_->{lvl} ne $LEVEL{$type{$_->{oid}}} } @r;
    
    ok( ! @bad, "the level is that of the interval's type" ) ||
	diag("    for example $bad[0]{nam}: $bad[0]{lvl}");
    ok( ! grep( { $_->{eag} !~ /^\d+\.\d{5}$/ || $_->{lag} !~ /^\d+\.\d{5}$/ } @r ),
	"the ages have five decimals" );
    
    my @lag = map { $_->{lag} } @r;
    
    is_deeply( \@lag, [ sort { $a <=> $b } @lag ], "the default order is youngest first" );
    
    my @older = $T->fetch_records("/intervals/list.json?scale_id=1&order=older", "older");
    my @eag = map { $_->{eag} } @older;
    
    is_deeply( \@eag, [ sort { $b <=> $a } @eag ], "order=older gives oldest first" );
    
    my @ma = $T->fetch_records("/intervals/list.json?max_ma=20&min_ma=5", "min/max");
    
    ok( @ma && ! grep( { $_->{eag} > 20 || $_->{lag} < 5 } @ma ),
	"min_ma and max_ma select the intervals within that range" );
    
    my ($single) = $T->fetch_records("/intervals/single.json?id=34", "single");
    my ($listed) = grep { $_->{oid} eq '34' } @r;
    
    is_deeply( $single, $listed, "intervals/single gives the same record" );
    
    my $response = $T->fetch_nocheck("/intervals/single.json?id=999999", "unknown");
    
    $T->ok_response_code('200', "an unknown interval gets a 200 response");
    $T->ok_no_records($response, "with no records");
};


# Check scales/list and scales/single: timescale 1 has its levels, the others one empty
# level, as in data1.1.

subtest 'scales' => sub {
    
    my @r = $T->fetch_records("/scales/list.json", "list");
    my @r2 = $T2->fetch_records("/timescales/list.json?all_records&extids=no", "1.2 list");
    
    is( scalar(@r), scalar(@r2), "the same number of timescales as data1.2" );
    
    my ($s1) = grep { $_->{oid} eq '1' } @r;
    
    is_deeply( [ map { $_->{nam} } @{$s1->{lvs}} ], [ qw(Eon Era Period Epoch Age) ],
	       "timescale 1 has the five levels" );
    is( $s1->{nlv}, 5, "and the number of levels" );
    
    my @t = $T->fetch_records("/scales/single.txt?id=1", "txt", { type => 'text' });
    
    is( scalar(@t), 5, "txt: one record for each level" );
    
    my ($s2) = $T->fetch_records("/scales/single.json?id=2", "single 2");
    
    is( $s2->{nlv}, 0, "another timescale has no levels" );
};


# Check strata/list and strata/auto: one record for each name and rank, with the counts
# of collections and occurrences, sorted by name.

subtest 'strata' => sub {
    
    my ($m) = $T->fetch_records("/strata/list.json?name=$FORMATION", "name");
    my @c = $T2->fetch_records("/colls/list.json?formation=$FORMATION&rowcount&limit=1", "1.2 colls");
    my $colls = $T2->get_meta('last', 'records_found');
    
    is( $m->{nam}, $FORMATION, "name selects the stratum" );
    is( $m->{rnk}, 'formation', "with its rank" );
    is( $m->{nco}, $colls, "and the number of its collections" );
    
    my @box = $T->fetch_records("/strata/list.json?$BOX&rank=formation", "box");
    
    ok( @box > 100 && ! grep( { $_->{rnk} ne 'formation' } @box ), "rank selects formations" );
    
    my @names = map { lc $_->{nam} } grep { $_->{nam} =~ /^\w/ } @box;
    
    is_deeply( \@names, [ sort @names ], "they are sorted by name" );
    
    my @auto = $T->fetch_records("/strata/auto.json?name=Morr&limit=10", "auto");
    
    ok( @auto && ! grep( { $_->{nam} !~ /^Morr/i } @auto ), "strata/auto matches a prefix" );
};


# Check people/single and people/list.

subtest 'people' => sub {
    
    my ($p) = $T->fetch_records("/people/single.json?id=$PERSON", "single");
    my ($p2) = $T2->fetch_records("/people/single.json?id=$PERSON&extids=no", "1.2 single");
    
    is( $p->{nam}, $p2->{nam}, "people/single gives the person" );
    ok( $p->{ist} && $p->{ctr}, "with the institution and country" );
    
    my (@last) = split / /, $p->{nam};
    my @l = $T->fetch_records("/people/list.json?name=$last[-1]%25", "list");
    
    ok( grep( { $_->{oid} eq $PERSON } @l ), "people/list finds the person by last name" );
    
    my $response = $T->fetch_nocheck("/people/single.json?id=99999999", "unknown");
    
    $T->ok_response_code('200', "an unknown person gets a 200 response");
    $T->ok_no_records($response, "with no records");
};


# Check refs/single and refs/list.

subtest 'refs' => sub {
    
    my ($r) = $T->fetch_records("/refs/single.json?id=$REF&show=both", "single");
    
    is( $r->{oid}, $REF, "refs/single gives the reference" );
    ok( $r->{ref} && $r->{al1}, "show=both gives the formatted reference and the fields" );
    is( $r->{rtp}, 'ref', "the reference type is 'ref'" );
    
    my @a = $T->fetch_records("/refs/list.json?author=$AUTHOR", "author");
    
    ok( @a && ! grep( { join(' ', $_->{al1} // '', $_->{al2} // '', $_->{oau} // '') !~ /$AUTHOR/ }
		      @a ), "author selects that author's references" );
    
    my @y = $T->fetch_records("/refs/list.json?author=$AUTHOR&year=2009", "year");
    
    ok( @y && @y < @a && ! grep( { $_->{pby} ne '2009' } @y ), "year selects by year" );
    
    my @o = $T->fetch_records("/refs/list.json?author=$AUTHOR&order=year.desc", "order");
    my @years = map { $_->{pby} } @o;
    
    is_deeply( \@years, [ sort { $b <=> $a } @years ], "order=year.desc sorts by year" );
    
    my $ris = $T->fetch_url("/refs/list.ris?author=$AUTHOR", "ris: response OK");
    
    ok( $ris && $ris->content =~ /^TY  - /m, "ris gives the references" );
};


# Check config: the clusters, ranks and continents, as in data1.2.

subtest 'config' => sub {
    
    my @r = $T->fetch_records("/config.json?show=all", "all");
    my @r2 = $T2->fetch_records("/config.json?show=clusters,ranks,continents", "1.2 all");
    
    is( scalar(@r), scalar(@r2), "show=all gives the clusters, ranks and continents" );
    
    my @con = grep { $_->{cfg} eq 'con' } @r;
    
    ok( @con && ! grep( { ! $_->{cod} } @con ), "the continents have their codes" );
    ok( ! grep( { $_->{cfg} eq 'trn' && $_->{cod} !~ /^\d+$/ } @r ), "the ranks have their codes" );
    
    $T->fetch_records("/config.json?count&show=clusters", "count");
    
    is( $T->get_meta('last', 'records_found'), 3, "count gives the number of clusters" );
};


# Check that taxa/match, which was never used, is not available.

subtest 'taxa/match' => sub {
    
    $T->fetch_nocheck("/taxa/match.json?name=Canis", "taxa/match");
    $T->ok_response_code('404', "taxa/match gets a 404 response");
};


# Check the documentation: the main page describes the recent changes, every page that it
# links to (directly or not) exists, and fields that are always empty are not listed.

subtest 'documentation' => sub {
    
    my $index = $T->fetch_url("/index.html", "main page") || return;
    
    like( $index->content, qr{RECENT CHANGES}, "the main page describes the recent changes" );
    
    my @todo = ('/index.html');
    my %seen = ('/index.html' => 1);
    my (@broken, %page);
    
    while ( my $path = shift @todo )
    {
	my $response = $T->fetch_nocheck($path, "page $path");
	
	unless ( $response && $response->is_success )
	{
	    push @broken, $path;
	    next;
	}
	
	$page{$path} = $response->content;
	
	foreach my $link ( $page{$path} =~ m{href="/data1\.1(/[^"#?]+\.html)"}g )
	{
	    push @todo, $link unless $seen{$link}++;
	}
    }
    
    ok( keys %page > 30, "the pages are found" );
    ok( ! @broken, "every linked page exists" ) ||
	diag("    for example $broken[0]");
    
    unlike( $page{'/colls/list_doc.html'} // '', qr{lv4|lv5},
	    "colls/list does not list the empty cluster levels" );
    ok( ! grep( { m{href="[^"]*taxa/(icon|list_images|match)\b} } values %page ),
	"no page links to an operation that was removed" );
};
