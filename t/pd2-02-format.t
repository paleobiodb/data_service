# -*- mode: cperl -*-
#
# PBDB 1.2
# --------
#
# The purpose of this file is to test the details of how the data service formats its
# responses: the error responses in each format, the elapsed time, the data information
# for an operation that returns a single record, the header of the RIS format, and the
# structure and links of the documentation pages.
#
# Added by Claude under the guidance of Michael McClennen.
#
# These checks were made by pb2-01-basic.t, pb2-02-doc.t, and pb2-03-info.t and are not
# made by pd2-01-general.t. Each subtest fetches everything it needs, and does not
# depend on the others.

use strict;

use Test::More tests => 8;

use lib qw(lib ../lib t);

use Tester;
use LWP::UserAgent;


# Use the following taxon and author in the tests. If these ever become unsuitable, they
# can be replaced with other values here.

my $TAXON = 'Canis';			# a genus
my $AUTHOR = 'Raup';			# an author of at least one reference
my $NOT_A_TAXON = 'not_a_taxon_name';	# a name that is not in the database

my $PROVIDER = 'The Paleobiology Database';

# Start by creating an instance of the Tester class, with which to conduct the
# following tests.

my $T = Tester->new({ prefix => 'data1.2' });

# Some requests are made directly, so that the Tester does not try to parse their bodies.

my $UA = LWP::UserAgent->new(timeout => 60);
my $BASE = $T->{base_url};


# Return the error messages listed in the body of an HTML error response. The warnings
# follow in a separate list.

sub html_errors {
    
    my ($content) = @_;
    
    my ($list) = $content =~ qr{ <ul> (.*?) </ul> }xs;
    
    return ($list // '') =~ m{ <li> (.*?) </li> }xsg;
}


# Return the value given by a text response for the specified header field, in csv
# format.

sub text_header {
    
    my ($content, $name) = @_;
    
    foreach my $line ( split /\r?\n/, $content )
    {
	return $1 if $line =~ qr{ ^ "\Q$name\E","([^"]*)" }xs;
	last if $line =~ qr{ ^ "Records:" }xs;
    }
    
    return;
}


# Check the error responses in each format. The json format gives a json body; the text
# formats give an HTML page with the same messages. Every error response must allow any
# origin; the HTML pages for errors that occurred before the operation was executed (a
# bad parameter, a format not available, an unknown path) did not.

subtest 'error responses' => sub {
    
    my @cases = ( [ "/taxa/single.%s?foo=bar", '400', [ qr{parameter 'foo'}, qr{'name'.*'id'|'id'.*'name'} ],
		    "a bad parameter" ],
		  [ "/taxa/single.%s?name=$NOT_A_TAXON", '404', [ qr{not found}, qr{$NOT_A_TAXON} ],
		    "a name not found" ],
		  [ "/taxa/foo.%s", '404', [ qr{not found} ], "an unknown path" ] );
    
    foreach my $c ( @cases )
    {
	my ($pattern, $code, $messages, $label) = @$c;
	
	my $json = $UA->get($BASE . sprintf($pattern, 'json'));
	my $body = eval { JSON::decode_json($json->content) } || { };
	my @json_errors = @{$body->{errors} || []};
	
	is( $json->code, $code, "json: $label gets a $code response" );
	like( $json->header('Content-Type'), qr{ ^ application/json; \s* charset=utf-8 }xsi,
	      "json: the error is given as json" );
	is( $json->header('Access-Control-Allow-Origin'), '*', "json: the error allows any origin" );
	is( $body->{status_code}, $code, "json: the body gives the status code" );
	
	foreach my $m ( @$messages )
	{
	    ok( grep( { $_ =~ $m } @json_errors ), "json: the errors match $m" ) ||
		diag("    errors: @json_errors");
	}
	
	foreach my $format ( qw(txt csv tsv) )
	{
	    my $response = $UA->get($BASE . sprintf($pattern, $format));
	    my $content = $response->content;
	    my @errors = html_errors($content);
	    
	    is( $response->code, $code, "$format: $label gets a $code response" );
	    like( $response->header('Content-Type'), qr{ ^ text/html; \s* charset=utf-8 }xsi,
		  "$format: the error is given as HTML" );
	    is( $response->header('Access-Control-Allow-Origin'), '*',
		"$format: the error allows any origin" );
	    like( $content, qr{ <title> $code \s }xs, "$format: the page gives the status code" );
	    
	    # The message for an unknown path names the path, with the suffix of the
	    # format.
	    
	    my @expected = map { s{ [.]json\b }{.$format}xsgr } @json_errors;
	    
	    is_deeply( \@errors, \@expected, "$format: the page gives the same errors as json" );
	}
    }
    
    my $bad_format = $UA->get("$BASE/taxa/list.xml?base_name=$TAXON");
    
    is( $bad_format->code, '415', "a format not available gets a 415 response" );
    is( $bad_format->header('Access-Control-Allow-Origin'), '*', "which allows any origin" );
};


# Check the elapsed time, which json always gives and the text formats give with the
# record counts.

subtest 'elapsed time' => sub {
    
    my $json = $UA->get("$BASE/taxa/list.json?base_name=$TAXON");
    my $body = eval { JSON::decode_json($json->content) } || { };
    
    ok( defined $body->{elapsed_time} && $body->{elapsed_time} > 0, "json gives the elapsed time" );
    
    my $plain = $UA->get("$BASE/taxa/list.txt?base_name=$TAXON")->content;
    my $counts = $UA->get("$BASE/taxa/list.txt?base_name=$TAXON&rowcount")->content;
    
    ok( ! defined text_header($plain, 'Elapsed Time'), "txt does not give it by default" );
    ok( (text_header($counts, 'Elapsed Time') // 0) > 0, "txt gives it with rowcount" );
};


# Check 'datainfo' for an operation that returns a single record. The parameters are
# given with their canonical names, so 'name' is given as 'taxon_name'.

subtest 'datainfo for a single record' => sub {
    
    my $json = $UA->get("$BASE/taxa/single.json?name=$TAXON&datainfo&rowcount");
    my $info = eval { JSON::decode_json($json->content) } || { };
    
    is( $info->{data_provider}, $PROVIDER, "json gives the data provider" );
    is( $info->{data_source}, $PROVIDER, "and the data source" );
    is( $info->{data_license}, "Creative Commons CC0", "and the license" );
    like( $info->{license_url}, qr{ ^ https://creativecommons[.]org/ }xs, "and the license URL" );
    like( $info->{documentation_url}, qr{ /data1[.]2/taxa/single_doc[.]html $ }xs,
	  "and the documentation URL" );
    like( $info->{data_url}, qr{ /data1[.]2/taxa/single[.]json[?]name=$TAXON }xs, "and the data URL" );
    like( $info->{access_time}, qr{ \d\d\d\d-\d\d-\d\d \s+ \d\d:\d\d:\d\d \s+ GMT $ }xs,
	  "and the access time" );
    is( $info->{title}, "PBDB Data Service", "and the title" );
    is_deeply( $info->{parameters}, { taxon_name => $TAXON }, "and the parameters" );
    is( $info->{records_found}, 1, "and the number of records found" );
    is( ref $info->{records} eq 'ARRAY' && $info->{records}[0]{nam}, $TAXON, "and the record" );
    
    my $txt = $UA->get("$BASE/taxa/single.txt?name=$TAXON&datainfo")->content;
    
    is( text_header($txt, 'Data Provider'), $PROVIDER, "txt gives the data provider" );
    is( text_header($txt, 'Data Source'), $PROVIDER, "and the data source" );
    is( text_header($txt, 'Data License'), "Creative Commons CC0", "and the license" );
    like( text_header($txt, 'License URL'), qr{ ^ https://creativecommons[.]org/ }xs,
	  "and the license URL" );
    like( text_header($txt, 'Documentation URL'), qr{ /taxa/single_doc[.]html $ }xs,
	  "and the documentation URL" );
    like( text_header($txt, 'Access Time'), qr{ GMT $ }xs, "and the access time" );
    is( text_header($txt, 'Title'), "PBDB Data Service", "and the title" );
    like( $txt, qr{ ^ "Parameters:" \r?\n "","taxon_name","$TAXON" \r?\n "Records:" }xm,
	  "and the parameters" );
    like( $txt, qr{ "Records:" \r?\n "orig_no" .* \n "\d+","\d+","txn","[^"]*","genus","$TAXON" }xs,
	  "and the record" );
};


# Check the header of the RIS format and its entries for the data source and the
# documentation.

subtest 'ris header' => sub {
    
    my $response = $UA->get("$BASE/refs/list.ris?ref_author=$AUTHOR&datainfo");
    my $body = $response->content;
    
    is( $response->code, '200', "ris fetch" );
    like( $body, qr{ ^ Provider: \s \Q$PROVIDER\E \r?$ }xm, "the header gives the provider" );
    like( $body, qr{ ^ Database: \s \Q$PROVIDER\E \r?$ }xm, "and the database" );
    like( $body, qr{ ^ Content: \s text/plain; \s charset="utf-8" \r?$ }xm, "and the content type" );
    
    my ($source) = $body =~ qr{ ( ^ TY \s\s - \s GEN \r?\n TI \s\s - \s Data \s Source .*? ^ ER \s\s - ) }xms;
    my ($doc) = $body =~ qr{ ( ^ TY \s\s - \s GEN \r?\n TI \s\s - \s Documentation .*? ^ ER \s\s - ) }xms;
    
    ok( $source, "there is an entry for the data source" ) || return;
    like( $source, qr{ ^ DP \s\s - \s \Q$PROVIDER\E }xm, "which gives the provider" );
    like( $source, qr{ ^ UR \s\s - \s https?://\S+/refs/list[.]ris[?]ref_author=$AUTHOR }xm,
	  "and the data URL" );
    like( $source, qr{ ^ Y2 \s\s - \s .* \d\d\d\d-\d\d-\d\d .* GMT }xm, "and the access time" );
    like( $source, qr{ ^ KW \s\s - \s ref_author \s = \s $AUTHOR \r?$ }xm, "and the parameters" );
    like( $doc, qr{ ^ UR \s\s - \s https?://\S+/refs/list_doc[.]html }xm,
	  "there is an entry for the documentation" );
    like( $body, qr{ ^ TY \s\s - \s (?!GEN) [A-Z]+ \r?\n (?: (?!ER) .* \n )*? AU \s\s - \s $AUTHOR }xm,
	  "the references follow" );
};


# Check the HTML page for an operation.

subtest 'operation page html' => sub {
    
    my $content = $UA->get("$BASE/taxa/single_doc.html")->content;
    
    like( $content, qr{ <h1 \s id="title"> [^<]* PBDB [^<]* </h1> }xs, "the page has a header" );
    like( $content, qr{ <h2 \s class="pod_heading" \s id="DESCRIPTION" }xs, "and a description" );
    like( $content, qr{ href="/data1[.]2/taxa/single[.]json[?] }xs, "the usage links to examples" );
    like( $content, qr{ <td \s class="pod_term"[^>]*> show }xs, "the parameters are given in a table" );
    like( $content, qr{ \bGET\b }xs, "the methods include GET" );
    like( $content, qr{ <td \s class="pod_def"> basic </td> }xs, "the response gives the block 'basic'" );
    like( $content, qr{ <td \s class="pod_def"> crmod </td> }xs, "and the block 'crmod'" );
    like( $content, qr{ >JSON \s format< }xs, "the formats are listed" );
    like( $content, qr{ >Compact \s field \s names< }xs, "and the vocabularies" );
    like( $content, qr{ href="mailto:([^"]+)"> \1 }xs, "the contact gives an address" );
};


# Check the POD page for an operation.

subtest 'operation page pod' => sub {
    
    my $content = $UA->get("$BASE/taxa/single_doc.pod")->content;
    
    like( $content, qr{ ^ =encoding \s utf8 $ }xm, "the page gives the encoding" );
    like( $content, qr{ ^ =for \s wds_title \s .* PBDB .* Single \s taxon }xmi, "and the title" );
    like( $content, qr{ ^ =head3 \s L<[^|]+[|]/data1[.]2/> \s E<gt> .* Single \s taxon }xmi,
	  "and the navigation" );
    like( $content, qr{ ^ L</data1[.]2/taxa/single[.](?:json|txt)[?]\w+= }xm, "the usage links to examples" );
    like( $content, qr{ ^ =item \s show $ }xm, "the parameters include 'show'" );
    like( $content, qr{ C<GET> }xs, "the methods include GET" );
    like( $content, qr{ ^ =for \s wds_table_header \s Field \s name }xm, "the response fields are a table" );
};


# Check the page for a category of operations.

subtest 'category page' => sub {
    
    my $html = $UA->get("$BASE/taxa_doc.html")->content;
    my $pod = $UA->get("$BASE/taxa_doc.pod")->content;
    
    like( $html, qr{ <title> [^<]* PBDB [^<]* </title> }xs, "the html page has a title" );
    like( $html, qr{ <h2 [^>]* id="DESCRIPTION" }xs, "and a description" );
    like( $html, qr{ <h2 [^>]* id="SYNOPSIS" }xs, "and a synopsis" );
    like( $html, qr{ CONTACT</h2> }xs, "and the contact" );
    like( $html, qr{ href="/data1[.]2/taxa/opinions_doc[.]html" }xs, "and links to the operations" );
    
    like( $pod, qr{ ^ =for \s wds_title \s .* PBDB }xm, "the pod page has a title" );
    like( $pod, qr{ ^ =head3 \s L<PBDB }xm, "and the navigation" );
    is_deeply( [ $pod =~ m{ ^ =head2 \s+ (\S+) }xmg ], [ qw(DESCRIPTION SYNOPSIS CONTACT) ],
	       "and the sections" );
    like( $pod, qr{ ^ =item \s L<Opinions \s about \s taxa[|]/data1[.]2/taxa/opinions_doc[.]html> }xmi,
	  "and links to the operations" );
};


# Check that every link in the documentation pages, in HTML and in POD, has been
# translated into a URL. A link to a node is written as 'node:path' and a link to an
# operation as 'op:path'.

subtest 'link translation' => sub {
    
    my @queue = ('/data1.2/');
    my %seen = ('/data1.2/' => 1);
    my (@bad, $pages);
    
    (my $base = $BASE) =~ s{ /data1[.]2/? $ }{}xs;
    
    while ( my $page = shift @queue )
    {
	my $response = $UA->get("$base$page");
	next unless $response->is_success;
	
	$pages++;
	
	my $html = $response->decoded_content;
	
	push @bad, "$page: $1" while $html =~ m{ ( (?:href|src)="(?:node|op|path): [^"]* ") }xsg;
	
	(my $pod_url = $page) =~ s{ [.]html $ }{.pod}xs;
	$pod_url .= "index.pod" if $pod_url =~ m{ / $ }xs;
	
	my $pod = $UA->get("$base$pod_url");
	
	if ( $pod->is_success )
	{
	    my $text = $pod->decoded_content;
	    push @bad, "$pod_url: $1" while $text =~ m{ ( L< [^>|]* [|] (?:node|op|path): [^>]* > ) }xsg;
	}
	
	else
	{
	    push @bad, "$pod_url: " . $pod->code;
	}
	
	while ( $html =~ m{ href="(/data1[.]2/[^"#?]*(?:_doc[.]html|/))" }xsg )
	{
	    push @queue, $1 unless $seen{$1}++;
	}
    }
    
    ok( $pages > 50, "the documentation pages were found" );
    ok( ! @bad, "every link is translated, and every page is also given as pod" ) ||
	diag(join("\n", map { "    $_" } @bad));
};
