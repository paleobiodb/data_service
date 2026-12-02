# -*- mode: cperl -*-
#
# PBDB 1.2
# --------
#
# The purpose of this file is to test the features that the data service provides for
# every operation: the output formats and their headers, the special parameters, the
# error responses, and the documentation pages, including the links among them.
#
# Added by Claude under the guidance of Michael McClennen.
#
# These features are provided by Web::DataService rather than by the code of each
# operation, so they are tested here with a few representative operations. Each subtest
# fetches everything it needs, and does not depend on the others.

use strict;

use Test::More tests => 8;

use lib qw(lib ../lib t);

use Tester;
use LWP::UserAgent;


# Use the following taxon and author in the tests. If these ever become unsuitable, they
# can be replaced with other values here.

my $TAXON = 'Canis';			# a genus with more than 20 names in its subtree
my $AUTHOR = 'Raup';			# an author of at least 3 references

my $LIST = "/taxa/list.%s?base_name=$TAXON";

# Start by creating an instance of the Tester class, with which to conduct the
# following tests.

my $T = Tester->new({ prefix => 'data1.2' });


# Return the lines of the body of a response, without line endings.

sub body_lines {
    
    my ($response) = @_;
    
    return split /\r?\n|\r/, ($response ? $response->content : '');
}


# Return the value given by a text response for the specified header field, such as
# 'Records Found', in csv or tsv format.

sub text_header {
    
    my ($response, $name) = @_;
    
    foreach my $line ( body_lines($response) )
    {
	return $1 if $line =~ qr{ ^ "?\Q$name\E"? [,\t] "? ([^"]*) }xs;
	last if $line =~ qr{ ^ "?Records:"? $ }xs;
    }
    
    return;
}


# Check the output formats and their headers. Each format must give the same records.

subtest 'formats' => sub {
    
    my %type = ( json => 'application/json', txt => 'text/plain', csv => 'text/csv',
		 tsv => 'text/tab-separated-values' );
    my %names;
    
    foreach my $format ( qw(json txt csv tsv) )
    {
	my $url = sprintf($LIST, $format);
	$url .= "&vocab=pbdb" if $format eq 'json';
	
	my $response = $T->fetch_url($url, "$format fetch") || next;
	
	$T->ok_content_type($response, $type{$format}, 'utf-?8', "$format content type");
	is( $response->header('Access-Control-Allow-Origin'), '*', "$format allows any origin" );
	
	if ( $format eq 'csv' || $format eq 'tsv' )
	{
	    like( $response->header('Content-Disposition'),
		  qr{ ^ attachment; \s* filename="pbdb_data[.]$format" }xs,
		  "$format is given as an attachment" );
	}
	
	else
	{
	    ok( ! $response->header('Content-Disposition'), "$format is not an attachment" );
	}
	
	my @records = $T->extract_records($response, "$format records");
	
	$names{$format} = [ map { $_->{taxon_name} } @records ];
    }
    
    ok( $names{json} && @{$names{json}} > 20, "the response gives the subtree" );
    
    foreach my $format ( qw(txt csv tsv) )
    {
	is_deeply( $names{$format}, $names{json}, "$format gives the same records as json" );
    }
    
    # The default vocabulary of json is 'com', and of the text formats 'pbdb'.
    
    my ($com) = $T->fetch_records(sprintf($LIST, 'json'), "json default vocabulary");
    my ($pbdb) = $T->fetch_records(sprintf($LIST, 'txt') . "&vocab=com", "txt with vocab=com");
    
    ok( $com && $com->{nam} && $com->{oid} =~ /^txn:/, "json uses the compact vocabulary" );
    ok( $pbdb && $pbdb->{nam}, "vocab=com selects it for txt" );
};


# Check limit, offset, and rowcount, in json and the text formats.

subtest 'limit, offset, rowcount' => sub {
    
    my @all = $T->fetch_records(sprintf($LIST, 'json'), "all");
    my @some = $T->fetch_records(sprintf($LIST, 'json') . "&limit=5&offset=3&rowcount",
				 "limit and offset");
    
    is_deeply( [ map { $_->{oid} } @some ], [ map { $_->{oid} } @all[3..7] ],
	       "limit and offset select the records" );
    is( $T->get_meta('last', 'records_found'), scalar(@all), "rowcount gives the number found" );
    is( $T->get_meta('last', 'records_returned'), 5, "and the number returned" );
    
    my $txt = $T->fetch_url(sprintf($LIST, 'txt') . "&limit=5&offset=3&rowcount", "txt rowcount");
    
    is( text_header($txt, 'Records Found'), scalar(@all), "txt gives the number found" );
    is( text_header($txt, 'Records Returned'), 5, "and the number returned" );
    is( text_header($txt, 'Record Offset'), 3, "and the offset" );
    
    my $tsv = $T->fetch_url(sprintf($LIST, 'tsv') . "&limit=5&rowcount", "tsv rowcount");
    
    is( text_header($tsv, 'Records Found'), scalar(@all), "tsv gives the number found" );
    
    my $none = $T->fetch_url(sprintf($LIST, 'txt') . "&limit=5", "txt without rowcount");
    
    ok( ! defined text_header($none, 'Records Found'), "without rowcount, the counts are not given" );
};


# Check 'datainfo', in json and the text formats.

subtest 'datainfo' => sub {
    
    my $url = sprintf($LIST, 'json') . "&limit=3&datainfo";
    
    my $json = $T->fetch_url($url, "json datainfo") || return;
    my $info = $T->extract_info($json, "json datainfo");
    
    is( $info->{data_provider}, "The Paleobiology Database", "json gives the data provider" );
    is( $info->{data_source}, "The Paleobiology Database", "and the data source" );
    is( $info->{data_license}, "Creative Commons CC0", "and the license" );
    like( $info->{license_url}, qr{ ^ https://creativecommons[.]org/publicdomain/zero/ }xs,
	  "and the license URL" );
    like( $info->{documentation_url}, qr{ /data1[.]2/taxa/list_doc[.]html $ }xs,
	  "and the documentation URL" );
    like( $info->{data_url}, qr{ /data1[.]2/taxa/list[.]json[?]base_name=$TAXON }xs,
	  "and the data URL" );
    like( $info->{access_time}, qr{ \d\d\d\d-\d\d-\d\d \s+ \d\d:\d\d:\d\d \s+ GMT $ }xs,
	  "and the access time" );
    is_deeply( $info->{parameters}, { base_name => $TAXON, limit => 3 }, "and the parameters" );
    
    foreach my $format ( qw(txt tsv) )
    {
	my $text = $T->fetch_url(sprintf($LIST, $format) . "&limit=3&datainfo", "$format datainfo");
	
	is( text_header($text, 'Data License'), "Creative Commons CC0", "$format gives the license" );
	like( text_header($text, 'Data URL'), qr{ /taxa/list[.]$format[?] }xs, "and the data URL" );
	
	my @records = $T->extract_records($text, "$format records after datainfo");
	
	is( scalar(@records), 3, "and the records follow" );
    }
};


# Check the special parameters that change the output: 'noheader', 'lb', 'textresult',
# 'save', 'extids', 'strict', and 'vocab'.

subtest 'special parameters' => sub {
    
    my ($first) = body_lines($T->fetch_url(sprintf($LIST, 'txt'), "with header"));
    my ($noheader) = body_lines($T->fetch_url(sprintf($LIST, 'txt') . "&noheader", "noheader"));
    my ($header_no) = body_lines($T->fetch_url(sprintf($LIST, 'txt') . "&header=no", "header=no"));
    
    like( $first, qr{ ^ "orig_no" }xs, "the text formats give a header line" );
    unlike( $noheader, qr{ orig_no }xs, "noheader leaves it out" );
    is( $header_no, $noheader, "and so does header=no" );
    
    # The line endings are checked with a request made directly, since the Tester cannot
    # parse a body with only carriage returns.
    
    my %ending = ( '' => "\r\n", cr => "\r", lf => "\n", crlf => "\r\n" );
    my $ua = LWP::UserAgent->new(timeout => 60);
    
    foreach my $lb ( sort keys %ending )
    {
	my $response = $ua->get($T->{base_url} . sprintf($LIST, 'txt') . ($lb ? "&lb=$lb" : ""));
	my ($ending) = $response->content =~ qr{ ^ [^\r\n]* ([\r\n]+) }xs;
	
	is( $ending, $ending{$lb}, $lb ? "lb=$lb gives its line ending" : "the default line ending is crlf" );
    }
    
    my $textresult = $T->fetch_url(sprintf($LIST, 'csv') . "&textresult", "textresult");
    my $save_no = $T->fetch_url(sprintf($LIST, 'csv') . "&save=no", "save=no");
    my $save_name = $T->fetch_url(sprintf($LIST, 'csv') . "&save=canis.csv", "save=name");
    
    $T->ok_content_type($textresult, 'text/plain', 'utf-?8', "textresult gives text/plain");
    ok( $textresult && ! $textresult->header('Content-Disposition'), "and not an attachment" );
    $T->ok_content_type($save_no, 'text/plain', 'utf-?8', "save=no gives text/plain");
    like( $save_name && $save_name->header('Content-Disposition'), qr{ filename="canis[.]csv" }xs,
	  "save gives the name of the file" );
    
    my ($plain) = $T->fetch_records(sprintf($LIST, 'txt'), "txt identifiers");
    my ($extids) = $T->fetch_records(sprintf($LIST, 'txt') . "&extids", "extids");
    
    like( $plain && $plain->{orig_no}, qr{ ^ \d+ $ }xs, "the text formats give numeric identifiers" );
    like( $extids && $extids->{orig_no}, qr{ ^ txn:\d+ $ }xs, "extids gives the prefixed identifiers" );
    
    $T->fetch_nocheck(sprintf($LIST, 'json') . "&show=foo", "bad show");
    
    $T->ok_response_code('200', "a bad value of 'show' gets a 200 response");
    $T->ok_warning_like(qr{show}, "with a warning");
    
    $T->fetch_nocheck(sprintf($LIST, 'json') . "&show=foo&strict", "bad show with strict");
    
    $T->ok_response_code('400', "with 'strict' it gets a 400 response");
    
    # A vocabulary that the operation does not support got a 200 response with an empty
    # record. One that it does is accepted.
    
    $T->fetch_nocheck(sprintf($LIST, 'json') . "&vocab=bibjson", "vocab not supported");
    
    $T->ok_response_code('400', "a vocabulary the operation does not support gets a 400 response");
    $T->ok_error_like(qr{vocabulary 'bibjson'}, "with the proper error");
    
    my ($bib) = $T->fetch_records("/refs/list.json?ref_author=$AUTHOR&vocab=bibjson&limit=1",
				  "vocab=bibjson for refs");
    
    ok( $bib && $bib->{title} && $bib->{author}, "refs/list gives bibjson" );
};


# Check the RIS format. Each entry, including the ones that give the data information
# and the counts, must end with 'ER'. The entry of the counts did not, and with 'offset'
# it got a 500 response.

subtest 'ris' => sub {
    
    my $response = $T->fetch_url("/refs/list.ris?ref_author=$AUTHOR&limit=2&offset=1&datainfo&rowcount",
				 "ris fetch") || return;
    
    like( $response->header('Content-Type'), qr{ ^ application/x-research-info-systems }xs,
	  "ris content type" );
    
    my @lines = body_lines($response);
    my (@entries, $current);
    
    foreach my $line ( @lines )
    {
	if ( $line =~ qr{ ^ TY \s\s - \s (.*) }xs )
	{
	    push @entries, $current if $current;
	    $current = { TY => $1, lines => [] };
	}
	
	elsif ( $current && $line =~ qr{ ^ ER \s\s - }xs )
	{
	    $current->{ended} = 1;
	    push @entries, $current;
	    $current = undef;
	}
	
	elsif ( $current && $line =~ qr{ ^ ([A-Z][A-Z0-9]) \s\s - \s? (.*) }xs )
	{
	    push @{$current->{lines}}, "$1 $2";
	}
    }
    
    push @entries, $current if $current;
    
    my @gen = grep { $_->{TY} eq 'GEN' } @entries;
    my @refs = grep { $_->{TY} ne 'GEN' } @entries;
    my ($counts) = grep { grep { /^TI Record Counts/ } @{$_->{lines}} } @gen;
    
    is( scalar(@gen), 3, "there are entries for the data source, documentation, and counts" );
    is( scalar(@refs), 2, "and one for each reference" );
    ok( ! grep( { ! $_->{ended} } @entries ), "every entry ends with 'ER'" );
    ok( $counts && grep( { /^KW Starting Index = 1$/ } @{$counts->{lines}} ),
	"the counts give the starting index" );
};


# Check the error responses.

subtest 'errors' => sub {
    
    my @cases = ( [ "/taxa/foo.json", '404', qr{not found}, "an unknown path" ],
		  [ "/taxa/list.xml?base_name=$TAXON", '415', undef, "a format not available" ],
		  [ "/taxa/list.json?base_name=$TAXON&foo=bar", '400', qr{parameter 'foo'},
		    "an unknown parameter" ],
		  [ "/taxa/list.json?base_name=$TAXON&vocab=foo", '400', qr{vocab}, "a bad vocabulary" ],
		  [ "/taxa/list.txt?base_name=$TAXON&lb=foo", '400', undef, "a bad line ending" ],
		  [ "/taxa/list.json", '400', qr{must specify|parameter}i, "no selector" ] );
    
    foreach my $c ( @cases )
    {
	my ($url, $code, $error, $label) = @$c;
	
	$T->fetch_nocheck($url, $label);
	
	$T->ok_response_code($code, "$label gets a $code response");
	$T->ok_error_like($error, "$label gets the proper error") if $error;
    }
    
    my $response = $T->fetch_nocheck("/taxa/list.json?base_name=$TAXON&foo=bar", "json error");
    my $body = $response && $T->decode_json_response($response);
    
    is( ref $body eq 'HASH' && $body->{status_code}, 400, "a json error gives the status code" );
};


# Check the documentation pages: the different ways of naming them, their content types,
# and their contents.

subtest 'documentation pages' => sub {
    
    my @urls = ( [ "/taxa/", 'text/html' ], [ "/taxa/index.html", 'text/html' ],
		 [ "/taxa/index.pod", 'text/plain' ], [ "/taxa_doc.html", 'text/html' ],
		 [ "/taxa_doc.pod", 'text/plain' ], [ "/taxa/single/", 'text/html' ],
		 [ "/taxa/single/index.html", 'text/html' ], [ "/taxa/single_doc.html", 'text/html' ],
		 [ "/taxa/single_doc.pod", 'text/plain' ], [ "/", 'text/html' ] );
    
    foreach my $u ( @urls )
    {
	my ($url, $type) = @$u;
	
	my $response = $T->fetch_url($url, "$url fetch") || next;
	
	$T->ok_content_type($response, $type, 'utf-?8', "$url content type");
	is( $response->header('Access-Control-Allow-Origin'), '*', "$url allows any origin" );
    }
    
    $T->fetch_nocheck("/nosuch_doc.html", "unknown page");
    
    $T->ok_response_code('404', "an unknown documentation page gets a 404 response");
    
    my $html = $T->fetch_url("/taxa/single_doc.html", "html page");
    my $content = $html ? $html->content : '';
    
    like( $content, qr{ <title> [^<]* PBDB [^<]* Single \s taxon [^<]* </title> }xs, "the page has a title" );
    like( $content, qr{ <img [^>]* src="/data1[.]2/images/ }xs, "and the logo" );
    like( $content, qr{ <a \s class="pod_link" \s href="/data1[.]2/"> }xs, "and a link to the top page" );
    
    my $pod = $T->fetch_url("/taxa/single_doc.pod", "pod page");
    my @pod = body_lines($pod);
    my @sections = map { / ^ =head2 \s+ (\S+) /x ? $1 : () } @pod;
    
    is_deeply( \@sections, [ qw(DESCRIPTION USAGE PARAMETERS METHODS RESPONSE FORMATS VOCABULARIES
				CONTACT) ], "the operation page has the proper sections" );
    
    my %section;
    my $s = '';
    
    foreach my $line ( @pod )
    {
	if ( $line =~ / ^ =head2 \s+ (\S+) /x ) { $s = $1 }
	else { $section{$s} .= "$line\n" }
    }
    
    like( $section{PARAMETERS}, qr{ ^ =item \s+ taxon_name $ }xm, "the parameters include 'taxon_name'" );
    like( $section{PARAMETERS}, qr{ ^ =item \s+ taxon_id $ }xm, "and 'taxon_id'" );
    like( $section{RESPONSE}, qr{ ^ =item \s+ taxon_name \s / \s nam }xm, "the response fields include taxon_name" );
    like( $section{FORMATS}, qr{ json_doc[.]html }xs, "the formats link to their documentation" );
    like( $section{VOCABULARIES}, qr{ C<pbdb> }xs, "the vocabularies include pbdb" );
    like( $section{VOCABULARIES}, qr{ C<com> }xs, "and com" );
    unlike( $section{VOCABULARIES}, qr{ C<(?:bibjson|dwc)> }xs, "but not bibjson or dwc" );
    like( $section{CONTACT}, qr{ L<([^|]+)[|]mailto:\1> }xs, "the contact section gives an address" );
    
    my $taxa = $T->fetch_url("/taxa_doc.pod", "category page");
    
    like( $taxa ? $taxa->content : '', qr{ =item \s+ L<Single \s taxon[|]/data1[.]2/taxa/single_doc[.]html> }xs,
	  "the category page lists the operations" );
};


# Check that every link among the documentation pages leads to a page, and that every
# example request in them is accepted. The People section had no page, and several
# examples named parameters, paths, or operations that do not exist. The examples in the
# change log record past versions, and are not checked. The examples of operations that
# change the data require a login (401) or the POST method (405), and are accepted with
# either of those responses.

subtest 'documentation links' => sub {
    
    my $ua = LWP::UserAgent->new(timeout => 60);
    my $base = $T->{base_url};
    
    $base =~ s{ /data1[.]2/? $ }{}xs;
    
    my @queue = ('/data1.2/');
    my %from = ('/data1.2/' => 'the top page');
    my (@bad, $pages, $examples);
    
    while ( my $page = shift @queue )
    {
	my $response = $ua->get("$base$page");
	
	unless ( $response->is_success )
	{
	    push @bad, "$page: " . $response->code . " (linked from $from{$page})";
	    next;
	}
	
	$pages++;
	
	my $content = $response->decoded_content;
	
	while ( $content =~ m{ href="(/data1[.]2/[^"#]*)" }xsg )
	{
	    my $link = $1;
	    $link =~ s/&amp;/&/g;
	    next if $from{$link};
	    $from{$link} = $page;
	    
	    if ( $link =~ m{ (?: _doc[.]html | / ) $ }xs )
	    {
		push @queue, $link;
	    }
	    
	    elsif ( $page !~ /changelog/ && $link !~ m{ /images/ | [.](?:css|js)$ }xs )
	    {
		my $example = $ua->get("$base$link");
		$examples++;
		
		push @bad, "$link: " . $example->code . " (example in $page)"
		    unless $example->is_success || $example->code =~ /^40[15]$/;
	    }
	}
    }
    
    ok( $pages > 50, "the documentation pages were found" );
    ok( $examples > 50, "and the example requests" );
    ok( ! @bad, "every link leads to a page, and every example is accepted" ) ||
	diag(join("\n", map { "    $_" } @bad));
};
