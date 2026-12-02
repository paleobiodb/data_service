# -*- mode: cperl -*-
#
# PBDB 1.2
# --------
#
# The purpose of this file is to test the module Tester.pm, on which all of the other test
# files depend: that it extracts records, errors, warnings, and the information about the
# response correctly from each format, and that its checks pass and fail when they should.
#
# Added by Claude under the guidance of Michael McClennen. This file replaces
# pb2-04-tester.t, which contained no tests.
#
# Most of the subtests give Tester responses with known contents, built here, so that they
# do not depend on the server or the data. The checks made by Tester are run inside
# 'intercept', so that whether each one passed or failed can be examined without being
# reported. The last subtest fetches from the server.

use strict;

use Test::More tests => 9;
use Test2::API qw(intercept);

use lib qw(lib ../lib t);

use Tester;
use HTTP::Response;
use Encode qw(encode_utf8);


# Start by creating an instance of the Tester class, with which to conduct the
# following tests.

my $T = Tester->new({ prefix => 'data1.2' });

# A name with a character that is not ASCII, to check the decoding of UTF-8.

my $NAME = "M\x{fc}ller";


# Return an HTTP::Response with the specified body, encoded as UTF-8, and the specified
# code and content type. The errors, warnings, and information about the response are
# extracted from it, as fetch_url does.

sub response {
    
    my ($body, $code, $type) = @_;
    
    my $r = HTTP::Response->new($code || 200, 'OK',
				[ 'Content-Type' => $type || 'text/plain; charset=utf-8' ],
				encode_utf8($body));
    
    $T->extract_errwarn($r, 0, "extract errors and warnings");
    
    return $r;
}


# Run the specified code, capturing the tests it makes rather than reporting them. Return
# the number that passed and the number that failed.

sub outcome {
    
    my ($code) = @_;
    
    my $events = intercept { $code->() };
    my @ok = grep { $_->isa('Test2::Event::Ok') } $events->event_list;
    
    return (scalar(grep { $_->pass } @ok), scalar(grep { ! $_->pass } @ok));
}


# Check that the specified code makes at least one test, and that all of them pass.

sub passes {
    
    my ($code, $message) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    my ($pass, $fail) = outcome($code);
    
    ok( $pass && ! $fail, $message ) || diag("    passed: $pass, failed: $fail");
}


# Check that the specified code makes no test that fails. Extracting records makes no test
# when it succeeds.

sub no_failure {
    
    my ($code, $message) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    my ($pass, $fail) = outcome($code);
    
    ok( ! $fail, $message ) || diag("    failed: $fail");
}


# Check that the specified code makes at least one test that fails.

sub fails {
    
    my ($code, $message) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    my ($pass, $fail) = outcome($code);
    
    ok( $fail, $message ) || diag("    passed: $pass, failed: $fail");
}


# Return the body of a response in csv or tsv format, with the specified lines, each a
# list of values, and the specified line ending.

sub text_body {
    
    my ($format, $ending, @lines) = @_;
    
    my $sep = $format eq 'csv' ? ',' : "\t";
    
    return join('', map { join($sep, map { $format eq 'csv' ? "\"$_\"" : $_ } @$_) . $ending }
		    @lines);
}


# The records, header, and information used for the text responses.

my @FIELDS = qw(orig_no taxon_name n_occs);
my @VALUES = ( [ 1, 'Canis', 710 ], [ 2, $NAME, 0 ], [ 3, 'Felis', 12 ] );
my @EXPECTED = map { my %r; @r{@FIELDS} = @$_; \%r } @VALUES;

my @INFO = ( [ 'Data Provider', 'The Paleobiology Database' ], [ 'Data License', 'Creative Commons CC0' ],
	     [ 'Parameters:' ], [ '', 'base_name', 'Canis' ], [ '', 'limit', '3' ] );
my @COUNTS = ( [ 'Elapsed Time', '0.01' ], [ 'Records Found', '130' ], [ 'Records Returned', '3' ],
	       [ 'Record Offset', '0' ] );


# Check the extraction of records and metadata from json.

subtest 'json' => sub {
    
    my $body = '{"elapsed_time":0.02,"records_found":130,"records_returned":3,' .
	'"warnings":["a warning"],"records":[' .
	join(',', map { '{"orig_no":"' . $_->[0] . '","taxon_name":"' . $_->[1] . '","n_occs":' . $_->[2] . '}' }
	     @VALUES) . ']}';
    
    my $r = response($body, 200, 'application/json; charset=utf-8');
    my @records = $T->extract_records($r, "json records");
    
    is_deeply( \@records, \@EXPECTED, "the records are extracted" );
    is( $T->get_meta($r, 'records_found'), 130, "and the number found" );
    is( $T->get_meta($r, 'records_returned'), 3, "and the number returned" );
    is( $T->get_meta($r, 'elapsed_time'), 0.02, "and the elapsed time" );
    is_deeply( [ $T->get_warnings($r) ], [ 'a warning' ], "and the warnings" );
    
    my $empty = response('{"records":[]}', 200, 'application/json');
    
    is_deeply( [ $T->extract_records($empty, "empty", { no_records_ok => 1 }) ], [ ],
	       "an empty list of records is extracted" );
    fails( sub { $T->extract_records($empty, "empty") }, "which fails without no_records_ok" );
};


# Check the extraction of records, metadata, and information from csv and tsv, with each
# line ending and with each kind of header. Lines ending with carriage returns alone
# ('lb=cr') could not be parsed.

subtest 'text formats' => sub {
    
    my %ending = ( crlf => "\r\n", lf => "\n", cr => "\r" );
    
    foreach my $format ( qw(csv tsv) )
    {
	foreach my $lb ( qw(crlf lf cr) )
	{
	    my $label = "$format with lb=$lb";
	    
	    my $plain = text_body($format, $ending{$lb}, \@FIELDS, @VALUES);
	    my $full = text_body($format, $ending{$lb}, @INFO, @COUNTS, [ 'Warning:', 'a warning' ],
				 [ 'Records:' ], \@FIELDS, @VALUES);
	    
	    my ($r, $f, @plain_records, @full_records);
	    
	    no_failure( sub { $r = response($plain); @plain_records = $T->extract_records($r, $label) },
		    "$label: the records are extracted with no failure" );
	    is_deeply( \@plain_records, \@EXPECTED, "$label: the records are correct" );
	    
	    no_failure( sub { $f = response($full); @full_records = $T->extract_records($f, $label) },
		    "$label, with a header: the records are extracted with no failure" );
	    is_deeply( \@full_records, \@EXPECTED, "$label, with a header: the records are correct" );
	    
	    is( $T->get_meta($f, 'records_found'), 130, "$label: the number found" );
	    is( $T->get_meta($f, 'records_returned'), 3, "$label: the number returned" );
	    is( $T->get_meta($f, 'elapsed_time'), '0.01', "$label: the elapsed time" );
	    is_deeply( [ $T->get_warnings($f) ], [ 'a warning' ], "$label: the warnings" );
	    
	    my $info = $T->extract_info($f, "$label info");
	    
	    is( $info->{'Data License'}, 'Creative Commons CC0', "$label: the information" );
	    is_deeply( $info->{parameters}, { base_name => 'Canis', limit => 3 }, "$label: the parameters" );
	}
    }
};


# Check that a line that cannot be parsed is reported, and that it does not affect the
# responses parsed after it. The parser reports its last error until another one occurs,
# so that every response parsed after one with an error failed.

subtest 'parse errors' => sub {
    
    my $bad = qq{"orig_no","taxon_name"\r\n"1","Ca"nis"\r\n};
    
    fails( sub { $T->extract_records(response($bad), "bad csv") },
	   "a line that cannot be parsed is reported" );
    
    my $good = response(text_body('csv', "\r\n", \@FIELDS, @VALUES));
    my @records;
    
    no_failure( sub { @records = $T->extract_records($good, "good csv") },
	    "a response parsed after it has no failure" );
    is_deeply( \@records, \@EXPECTED, "and its records are correct" );
    
    my $after = response(text_body('csv', "\r\n", @INFO, [ 'Records:' ], \@FIELDS, @VALUES));
    my $info;
    
    no_failure( sub { $info = $T->extract_info($after, "good info") }, "and so does its information" );
    is( $info && $info->{'Data License'}, 'Creative Commons CC0', "which is correct" );
};


# Check the extraction of records from RIS. The entries for the data source, the
# documentation, and the record counts are not records; with 'datainfo', the first two
# were returned as one record, followed by the third.

subtest 'ris' => sub {
    
    my $body = join("\r\n", "Provider: The Paleobiology Database",
		    "Database: The Paleobiology Database", 'Content: text/plain; charset="utf-8"', "",
		    "", "TY  - GEN", "TI  - Data Source", "DP  - The Paleobiology Database",
		    "KW  - base_name = Canis", "ER  - ",
		    "", "TY  - GEN", "TI  - Documentation", "UR  - http://example.org/doc", "ER  - ",
		    "", "TY  - GEN", "TI  - Record Counts", "KW  - Records Found = 2", "ER  - ",
		    "", "TY  - JOUR", "TI  - First title", "AU  - Raup, D.", "AU  - $NAME, K.", "ER  - ",
		    "", "TY  - BOOK", "TI  - Second title", "AU  - Foote, M.", "ER  - ", "");
    
    my @records = $T->extract_records(response($body), "ris records");
    
    is( scalar(@records), 2, "only the references are extracted" );
    is_deeply( [ map { $_->{TY} } @records ], [ 'JOUR', 'BOOK' ], "with their types" );
    is( $records[0]{TI}, 'First title', "and their titles" );
    is( $records[0]{AU}, "Raup, D.\t$NAME, K.", "and repeated fields are joined with tabs" );
    
    my $plain = join("\r\n", "", "TY  - JOUR", "TI  - Only title", "ER  - ", "");
    my @only = $T->extract_records(response($plain), "ris without datainfo");
    
    is( scalar(@only) == 1 && $only[0]{TI}, 'Only title', "without datainfo, the reference is extracted" );
};


# Check the extraction of errors and warnings from json and from the HTML error pages, and
# the checks on them.

subtest 'errors and warnings' => sub {
    
    my $json = response('{ "status_code": 400, "errors": ["unknown parameter \'foo\'", ' .
			'"you must specify either \'name\' or \'id\'"], "warnings": ["a warning"] }',
			400, 'application/json; charset=utf-8');
    
    is_deeply( [ $T->get_errors($json) ], [ "unknown parameter 'foo'", "you must specify either 'name' or 'id'" ],
	       "json: the errors are extracted" );
    is_deeply( [ $T->get_warnings($json) ], [ 'a warning' ], "json: and the warnings" );
    
    my $html = response("<html><head><title>404 Not Found</title></head>\n<body><h1>404 Not Found</h1>\n" .
			"<ul>\n<li>Taxon 'x' was not found</li>\n</ul>\n\n<h2>Warnings:</h2>\n<ul>\n" .
			"<li>The name 'x' did not match</li>\n</ul>\n\n</body></html>\n", 404,
			'text/html; charset=utf-8');
    
    is_deeply( [ $T->get_errors($html) ], [ "Taxon 'x' was not found" ], "html: the errors are extracted" );
    is_deeply( [ $T->get_warnings($html) ], [ "The name 'x' did not match" ], "html: and the warnings" );
    
    ok( $T->has_error_like($json, qr{parameter 'foo'}), "has_error_like finds an error" );
    ok( ! $T->has_error_like($json, qr{no such error}), "and not one that is not there" );
    ok( $T->has_warning_like($html, qr{did not match}), "has_warning_like finds a warning" );
    ok( ! $T->has_warning_like($html, qr{not found}), "and not an error" );
    
    passes( sub { $T->ok_error_like($json, qr{parameter 'foo'}, "error") }, "ok_error_like passes on a match" );
    fails( sub { $T->ok_error_like($json, qr{no such error}, "error") }, "and fails otherwise" );
    passes( sub { $T->ok_warning_like($html, qr{did not match}, "warning") },
	    "ok_warning_like passes on a match" );
    fails( sub { $T->ok_warning_like($html, qr{no such warning}, "warning") }, "and fails otherwise" );
    
    my $none = response(text_body('csv', "\r\n", \@FIELDS, @VALUES));
    
    is_deeply( [ $T->get_errors($none), $T->get_warnings($none) ], [ ],
	       "a response with neither has no errors or warnings" );
};


# Check the checks on the response itself.

subtest 'response checks' => sub {
    
    my $r = response('{"records":[]}', 404, 'application/json; charset=utf-8');
    
    passes( sub { $T->ok_content_type($r, 'application/json', 'utf-?8', "type") },
	    "ok_content_type passes on the type and charset" );
    fails( sub { $T->ok_content_type($r, 'text/plain', undef, "type") }, "and fails on another type" );
    fails( sub { $T->ok_content_type($r, 'application/json', 'latin1', "type") },
	   "and on another charset" );
    fails( sub { $T->ok_content_type($r, 'application/js', undef, "type") }, "and on a prefix of the type" );
    
    passes( sub { $T->ok_response_code($r, '404', "code") }, "ok_response_code passes on the code" );
    passes( sub { $T->ok_response_code($r, '200, 404', "code") }, "and on a list including it" );
    fails( sub { $T->ok_response_code($r, '200', "code") }, "and fails on another code" );
    
    my $empty = response('{"records":[]}', 200, 'application/json');
    my $some = response('{"records":[{"oid":"txn:1"}],"records_found":1}', 200, 'application/json');
    
    passes( sub { $T->ok_no_records($empty, "none") }, "ok_no_records passes with no records" );
    fails( sub { $T->ok_no_records($some, "none") }, "and fails with records" );
    fails( sub { $T->ok_no_records($r, "none") }, "and with a code other than 200" );
    
    passes( sub { $T->cmp_ok_meta($some, 'records_found', '==', 1, "meta") }, "cmp_ok_meta passes" );
    fails( sub { $T->cmp_ok_meta($some, 'records_found', '>', 1, "meta") }, "and fails" );
};


# Check the cookies sent with each request, which the tests of logins use, and the count
# of errors.

subtest 'cookies and error counts' => sub {
    
    $T->clear_cookies;
    
    $T->set_cookie('session_id', 'SESSION-A');
    $T->set_cookie('other', 'x');
    
    is_deeply( [ sort split /; /, $T->{cookie_line} ], [ 'other=x', 'session_id=SESSION-A' ],
	       "set_cookie adds each cookie to the line sent with requests" );
    
    $T->set_cookie('session_id', 'SESSION-B');
    
    is_deeply( [ sort split /; /, $T->{cookie_line} ], [ 'other=x', 'session_id=SESSION-B' ],
	       "setting a cookie again replaces its value" );
    
    $T->set_cookie('other', '');
    
    is( $T->{cookie_line}, 'session_id=SESSION-B', "an empty value removes the cookie" );
    
    $T->clear_cookies;
    
    is( $T->{cookie_line}, '', "clear_cookies removes them all" );
    
    my $r = response('{ "status_code": 400, "errors": ["one", "two"] }', 400, 'application/json');
    
    passes( sub { $T->cmp_ok_errors($r, '==', 2, "count") }, "cmp_ok_errors passes on the count" );
    fails( sub { $T->cmp_ok_errors($r, '==', 1, "count") }, "and fails on another count" );
};


# Check the extraction of UTF-8 in each format. The names must be decoded the same way.

subtest 'utf8' => sub {
    
    my @csv = $T->extract_records(response(text_body('csv', "\r\n", \@FIELDS, @VALUES)), "csv");
    my @tsv = $T->extract_records(response(text_body('tsv', "\r\n", \@FIELDS, @VALUES)), "tsv");
    my @json = $T->extract_records(response('{"records":[{"taxon_name":"' . $NAME . '"}]}', 200,
					    'application/json'), "json");
    
    is( $csv[1]{taxon_name}, $NAME, "csv decodes UTF-8" );
    is( $tsv[1]{taxon_name}, $NAME, "and tsv" );
    is( $json[0]{taxon_name}, $NAME, "and json" );
};


# Check fetching from the server. A fetch that gets an error fails unless it is made with
# fetch_nocheck, and either way the response becomes the last response.

subtest 'fetching' => sub {
    
    my @records;
    
    passes( sub { @records = $T->fetch_records("/config.json?show=continents&rowcount", "fetch") },
	    "fetch_records passes" );
    ok( @records > 5 && ! grep( { ! $_->{nam} } @records ), "and gives the records" );
    is( $T->get_meta('last', 'records_found'), scalar(@records), "the last response gives the count" );
    
    fails( sub { $T->fetch_url("/config.json?show=continents&foo=bar", "fetch error") },
	   "fetch_url fails on an error response" );
    passes( sub { $T->fetch_nocheck("/config.json?show=continents&foo=bar", "fetch error"); ok(1) },
	    "fetch_nocheck does not" );
    is( $T->get_response_code('last'), '400', "the error response is the last response" );
    ok( $T->has_error_like(qr{parameter 'foo'}), "and its errors are extracted" );
    
    my $txt = $T->fetch_url("/config.txt?show=continents&lb=cr&rowcount", "fetch lb=cr");
    my @cr;
    
    no_failure( sub { @cr = $T->extract_records($txt, "lb=cr") }, "a response with lb=cr is parsed" );
    is( scalar(@cr), scalar(@records), "and gives the same records" );
    is( $T->get_meta($txt, 'records_found'), scalar(@records), "and the count" );
};
