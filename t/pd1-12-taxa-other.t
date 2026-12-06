# -*- mode: cperl -*-
#
# PBDB 1.1
# --------
#
# The purpose of this file is to test the operations /data1.1/taxa/refs, taxa/auto and
# taxa/thumb, which now run the data1.2 code (data1.1 rework), and that taxa/match is no
# longer available.
#
# Added by Claude under the guidance of Michael McClennen.
#
# These tests run against the live data, so they compare data1.1 with data1.2 rather
# than checking exact values. Each subtest fetches everything it needs, and does not
# depend on the others.

use strict;

use Test::More tests => 7;

use lib qw(lib ../lib t);

use Tester;


# Use the following values in the tests. If these ever become unsuitable, they can be
# replaced with other values here.

my $GENUS = 'Canis';			# a genus with authority and classification refs
my $BASE = 'Felis';			# a genus with authority, classification, and
					# opinion refs
my $FELIDAE = 'Felidae';		# a family whose refs include ones with editors
					# and with comments
my $FAMILY = 'Canidae';			# a family with many references
my $AUTHOR = 'Tedford';			# an author of some of the references of $FAMILY
my $AUTO_NAME = 'cani';			# a partial name for taxa/auto
my $IMAGE = 910;			# an image identifier for taxa/thumb

# Start by creating instances of the Tester class, for data1.1 and data1.2.

my $T = Tester->new({ prefix => 'data1.1' });
my $T2 = Tester->new({ prefix => 'data1.2' });


# Check the kinds of references that taxa/refs selects. By default these are the
# authority and classification references, as in data1.1.

subtest 'refs select' => sub {
    
    my @r = $T->fetch_records("/taxa/refs.json?base_name=$BASE", "default");
    
    ok( @r && ! grep( { $_->{rtp} !~ /^(auth|class)(,(auth|class))*$/ } @r ),
	"the default is the authority and classification references" ) ||
	    diag("    found '" . join("', '", map { $_->{rtp} } @r) . "'");
    
    my @r2 = $T2->fetch_records("/taxa/refs.json?base_name=$BASE&ref_type=auth,class" .
				"&taxon_status=valid&extids=no", "1.2");
    
    is_deeply( [ sort map { $_->{oid} } @r ], [ sort map { $_->{oid} } @r2 ],
	       "the same references as data1.2" );
    
    my @class = $T->fetch_records("/taxa/refs.json?name=$GENUS&select=classification",
				  "select=classification");
    
    ok( @class && ! grep( { $_->{rtp} !~ /class/ } @class ),
	"select=classification gives classification references" );
    
    my @all = $T->fetch_records("/taxa/refs.json?base_name=$BASE&select=all", "select=all");
    
    ok( @all > @r, "select=all gives more" );
    ok( grep( { $_->{rtp} =~ /opin/ } @all ), "including opinion references" );
    ok( ! grep( { $_->{rtp} =~ /occ|prim|coll/ } @all ), "but not occurrence or collection references" );
};


# Check the filters and relationships, which data1.1 ignored or failed on.

subtest 'refs filters' => sub {
    
    my @all = $T->fetch_records("/taxa/refs.json?base_name=$FAMILY", "all");
    my @by_author = $T->fetch_records("/taxa/refs.json?base_name=$FAMILY&author=$AUTHOR",
				      "author=$AUTHOR");
    
    ok( @by_author && @by_author < @all, "author selects some of the references" );
    ok( ! grep( { join(' ', $_->{al1} // '', $_->{al2} // '', $_->{oau} // '') !~ /$AUTHOR/ }
		@by_author ), "each of which has that author" );
    
    my @children = $T->fetch_records("/taxa/refs.json?name=$GENUS&rel=children", "rel=children");
    
    ok( @children, "rel=children gives the references of the children" );
    
    $T->fetch_records("/taxa/refs.json?base_name=$FAMILY&count&limit=5", "count");
    
    is( $T->get_meta('last', 'records_found'), scalar(@all), "count gives the number found" );
};


# Check the RIS and text formats, the editors, and the comments, which are output only
# with 'show=comments'.

subtest 'refs formats' => sub {
    
    my $ris = $T->fetch_url("/taxa/refs.ris?base_name=$FELIDAE", "ris: response OK") || return;
    my $content = $ris->content;
    
    ok( $content =~ /^TY  - /m, "ris: the references have a type line" );
    ok( $content =~ /^A2  - /m, "ris: editors are given" );
    ok( $content !~ /^N1  - /m, "ris: no comments without show=comments" );
    
    $ris = $T->fetch_url("/taxa/refs.ris?base_name=$FELIDAE&show=comments",
			 "ris comments: response OK") || return;
    
    ok( $ris->content =~ /^N1  - /m, "ris: comments with show=comments" );
    
    my @r = $T->fetch_records("/taxa/refs.json?base_name=$FELIDAE&show=comments", "json comments");
    
    ok( grep( { $_->{cmt} } @r ), "json: comments with show=comments" );
    ok( grep( { $_->{eds} } @r ), "json: editors are given" );
    
    my @t = $T->fetch_records("/taxa/refs.txt?base_name=$FELIDAE", "txt", { type => 'text' });
    
    ok( @t && $t[0]{reference_no} =~ /^\d+$/ && defined $t[0]{author1last} &&
	defined $t[0]{publication_type}, "txt: the records have the data1.1 fields" );
};


# Check taxa/auto. In the pbdb vocabulary the rank is a name, as in data1.1.

subtest 'auto' => sub {
    
    my @r = $T->fetch_records("/taxa/auto.json?name=$AUTO_NAME&limit=10", "auto");
    my @r2 = $T2->fetch_records("/taxa/auto.json?name=$AUTO_NAME&limit=10&extids=no", "1.2 auto");
    
    ok( @r, "names are found" );
    is_deeply( [ map { $_->{nam} } @r ], [ map { $_->{nam} } @r2 ], "the same ones as data1.2" );
    ok( ! grep( { $_->{oid} !~ /^\d+$/ || $_->{rnk} !~ /^\d+$/ } @r ),
	"with numeric identifiers and rank codes" );
    
    my @p = $T->fetch_records("/taxa/auto.json?name=$AUTO_NAME&limit=10&vocab=pbdb", "pbdb");
    
    ok( @p && ! grep( { $_->{taxon_rank} !~ /^[a-z]/ } @p ), "pbdb: the rank is a name" );
    
    $T->fetch_nocheck("/taxa/auto.json?name=", "empty name");
    $T->ok_response_code('400', "an empty name gets a 400 response");
};


# Check taxa/thumb: the image, and its description in JSON.

subtest 'thumb' => sub {
    
    my $png = $T->fetch_url("/taxa/thumb.png?id=$IMAGE", "png: response OK") || return;
    
    $T->ok_content_type($png, 'image/png', '', "png: the content type is image/png");
    ok( substr($png->content, 1, 3) eq 'PNG', "png: the content is a PNG image" );
    
    my ($r) = $T->fetch_records("/taxa/thumb.json?id=$IMAGE", "json");
    
    is( $r->{oid}, $IMAGE, "json: the image identifier" );
    ok( $r->{uid} && $r->{crd}, "json: the image has a uid and a credit" );
    
    $T->fetch_nocheck("/taxa/thumb.png?id=999999999", "png missing");
    $T->ok_response_code('404', "png: an unknown image gets a 404 response");
    
    my $response = $T->fetch_nocheck("/taxa/thumb.json?id=999999999", "json missing");
    $T->ok_response_code('200', "json: an unknown image gets a 200 response");
    $T->ok_no_records($response, "json: with no records");
};


# Check that taxa/refs returns an empty result for a name that is not found.

subtest 'refs not found' => sub {
    
    my $response = $T->fetch_nocheck("/taxa/refs.json?name=Xyzzyus%20fooi", "missing");
    
    $T->ok_response_code('200', "a name that is not found gets a 200 response");
    $T->ok_no_records($response, "with no records");
};


# Check that taxa/match is no longer available.

subtest 'match' => sub {
    
    $T->fetch_nocheck("/taxa/match.json?name=$GENUS", "taxa/match");
    $T->ok_response_code('404', "taxa/match gets a 404 response");
};
