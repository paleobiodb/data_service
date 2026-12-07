# -*- mode: cperl -*-
#
# PBDB 1.1
# --------
#
# The purpose of this file is to test the operation /data1.1/taxa/single, which now runs
# the data1.2 code (data1.1 rework). The output must keep the data1.1 form that the
# clients of data1.1 rely on: field names, numeric identifiers, and values that are JSON
# strings.
#
# Added by Claude under the guidance of Michael McClennen.
#
# These tests run against the live data, so they compare data1.1 with data1.2 rather
# than checking exact values. Each subtest fetches everything it needs, and does not
# depend on the others.

use strict;

use Test::More tests => 6;

use lib qw(lib ../lib t);

use Tester;


# Use the following taxa in the tests. If these ever become unsuitable, they can be
# replaced with other values here.

my $FAMILY = 'Dascillidae';		# a family with a common name
my $JUNIOR = 'Pachycyon';		# a junior synonym
my $VARIANT = 'Canis dirus';		# a name that is not the current spelling
my $MISSING = 'Xyzzyus fooi';		# a name that is not in the database

# The two calls that the main clients of data1.1 make, with the fields that each one
# must return in JSON.

my %CLIENT_SHOW = ( 'attr,nav' => [ qw(att prl prr prt kgl phl cll odl fml chl) ],
		    'app,nav,size' => [ qw(fea fla lea lla siz exs prl prt chl) ] );

# Start by creating instances of the Tester class, for data1.1 and data1.2.

my $T = Tester->new({ prefix => 'data1.1' });
my $T2 = Tester->new({ prefix => 'data1.2' });


# Return the first record fetched by the specified URL, or an empty hash if there is none.

sub fetch_one {
    
    my ($tester, $url, $label) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    my ($r) = $tester->fetch_records($url, $label);
    
    return $r || { };
}


# Check the two client calls. Every value must be a JSON string, the identifiers must
# be plain numbers, and 'rid' must be a list, as in data1.1.

subtest 'client calls' => sub {
    
    foreach my $show ( sort keys %CLIENT_SHOW )
    {
	my $response = $T->fetch_url("/taxa/single.json?name=$FAMILY&show=$show",
				     "show=$show: response OK") || next;
	
	# The header field 'elapsed_time' is a number, as it always was.
	
	my $content = $response->content;
	$content =~ s/"elapsed_time":[0-9.e-]+,?//;
	
	ok( $content !~ qr{ " : \s* -? [0-9] }xs, "show=$show: every value is a string" ) ||
	    diag("    found " . ($content =~ qr{ ( "\w+" : \s* -? [0-9.]+ ) }xs)[0]);
	
	ok( $content =~ qr{ "oid" : "\d+" }xs, "show=$show: 'oid' is a plain number" );
	ok( $content =~ qr{ "rid" : \[ "\d+" }xs, "show=$show: 'rid' is a list" );
	
	my ($r) = $T->extract_records($response, "show=$show: extract records");
	
	is( $r->{nam}, $FAMILY, "show=$show: the record is '$FAMILY'" );
	
	foreach my $key ( 'gid', 'rnk', 'nm2', 'sta', 'par', 'ext', @{$CLIENT_SHOW{$show}} )
	{
	    ok( defined $r->{$key} && $r->{$key} ne '', "show=$show: field '$key'" );
	}
	
	# In the block 'nav', ranks are names, and the records of supertaxa and subtaxa
	# have plain numeric identifiers.
	
	like( $r->{prr}, qr{^[a-z]}, "show=$show: 'prr' is a rank name" );
	
	ok( ref $r->{prt} eq 'HASH' && $r->{prt}{oid} =~ /^\d+$/ && $r->{prt}{gid} =~ /^\d+$/ &&
	    $r->{prt}{rnk} =~ /^[a-z]/, "show=$show: 'prt' is a data1.1 subtaxon record" );
	
	ok( ref $r->{chl} eq 'ARRAY' && @{$r->{chl}} &&
	    ! grep( { $_->{oid} !~ /^\d+$/ || $_->{rnk} !~ /^[a-z]/ } @{$r->{chl}} ),
	    "show=$show: 'chl' holds data1.1 subtaxon records" );
    }
};


# Check that a name or identifier selects the accepted name of the senior synonym, as
# data1.1 always did, and that the result agrees with data1.2.

subtest 'senior synonym' => sub {
    
    foreach my $name ( $JUNIOR, $VARIANT )
    {
	my $r2 = fetch_one($T2, "/taxa/single.json?name=$name&extids=no", "1.2 $name");
	
	next unless ok( $r2->{acn}, "1.2: '$name' has an accepted name" );
	
	my $r = fetch_one($T, "/taxa/single.json?name=$name", "1.1 name=$name");
	
	is( $r->{nam}, $r2->{acn}, "name=$name gives the accepted name" );
	is( $r->{gid}, $r2->{acc}, "and the accepted taxon" );
	ok( ! $r->{snr}, "with no senior synonym" );
	
	my $by_id = fetch_one($T, "/taxa/single.json?id=$r2->{oid}", "1.1 id=$r2->{oid}");
	
	is( $by_id->{nam}, $r2->{acn}, "id=$r2->{oid} gives the accepted name too" );
    }
    
    # The fields of data1.1 have the values of data1.2.
    
    my $r2 = fetch_one($T2, "/taxa/single.json?name=$FAMILY&show=common,attr&extids=no",
		       "1.2 $FAMILY");
    my $r = fetch_one($T, "/taxa/single.json?name=$FAMILY&show=attr", "1.1 $FAMILY");
    
    is( $r->{oid}, $r2->{vid} || $r2->{oid}, "'oid' is the number of the current spelling" );
    is( $r->{gid}, $r2->{oid}, "'gid' is the number of the taxon" );
    
    foreach my $key ( qw(nam rnk nm2 att par ext) )
    {
	is( $r->{$key}, $r2->{$key}, "'$key' is as in data1.2" );
    }
};


# Check that a name that is not found gives an empty result, as in data1.1, rather than a
# 404 response.

subtest 'not found' => sub {
    
    my $response = $T->fetch_nocheck("/taxa/single.json?name=$MISSING", "name=$MISSING");
    
    $T->ok_response_code('200', "a name that is not found gets a 200 response");
    $T->ok_no_records($response, "with no records");
};


# Check the 'show' values. The blocks 'phylo' and 'nav' include the kingdom. Values
# that data1.1 does not accept get a warning, even if data1.2 accepts them.

subtest 'show' => sub {
    
    my $r = fetch_one($T, "/taxa/single.json?name=$FAMILY&show=phylo", "show=phylo");
    
    ok( $r->{kgl} && $r->{phl} && $r->{cll} && $r->{odl} && $r->{fml},
	"show=phylo gives the classification, with the kingdom" );
    
    $r = fetch_one($T, "/taxa/single.json?name=$FAMILY&show=nav", "show=nav");
    
    ok( $r->{kgl}, "show=nav gives the kingdom" );
    
    my $response = $T->fetch_url("/taxa/single.json?name=$FAMILY&show=attr,class",
				 "show=attr,class: response OK");
    
    $T->ok_warning_like($response, qr{class}, "show=class gets a warning");
    
    ($r) = $T->extract_records($response, "show=attr,class: extract records");
    
    ok( $r->{att}, "show=attr,class gives the attribution" );
    ok( ! defined $r->{cll}, "but not the class" );
    
    $r = fetch_one($T, "/taxa/single.json?name=$FAMILY&show=entname,crmod,img,size",
		   "show=entname,crmod,img,size");
    
    foreach my $key ( qw(ath ent dcr dmd img siz exs) )
    {
	ok( defined $r->{$key} && $r->{$key} ne '', "field '$key'" );
    }
};


# Check the pbdb vocabulary in JSON, which an R client package uses, and the text format.

subtest 'pbdb vocabulary' => sub {
    
    my $r = fetch_one($T, "/taxa/single.json?name=$FAMILY&show=attr,app&vocab=pbdb",
		      "vocab=pbdb");
    
    is( $r->{taxon_name}, $FAMILY, "the field 'taxon_name'" );
    is( $r->{rank}, 'family', "the field 'rank', as a name" );
    
    foreach my $key ( qw(taxon_no orig_no record_type common_name attribution status
			 parent_no reference_no is_extant firstapp_ea lastapp_la) )
    {
	ok( defined $r->{$key} && $r->{$key} ne '', "the field '$key'" );
    }
    
    my ($t) = $T->fetch_records("/taxa/single.txt?name=$FAMILY&show=attr", "txt",
				{ type => 'text' });
    
    is( $t->{taxon_name}, $FAMILY, "txt: the field 'taxon_name'" );
    is( $t->{rank}, 'family', "txt: the field 'rank'" );
    is( $t->{is_extant}, $r->{is_extant}, "txt: the field 'is_extant'" );
};


# Check that a parameter error gets a 400 response with a data1.1 error message.

subtest 'errors' => sub {
    
    $T->fetch_nocheck("/taxa/single.json?name=$FAMILY&id=1", "name and id");
    $T->ok_response_code('400', "name and id together get a 400 response");
    
    $T->fetch_nocheck("/taxa/single.json?id=abc", "id=abc");
    $T->ok_response_code('400', "a bad id gets a 400 response");
    $T->ok_error_like(qr{'id'}, "with an error about 'id'");
};
