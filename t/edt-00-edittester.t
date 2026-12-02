#
# EditTransaction project
# -----------------------
#
# This file contains unit tests for the EditTester class, on which all of the other
# EditTransaction test files depend. It covers the subroutines that edt-06, edt-07,
# and edt-08 do not: the checks on whether a transaction can proceed, the selection
# of conditions, the checks on errors and warnings alone and on all of the conditions
# matching a filter, ok_result, the listing of errors and warnings, ok_has_action,
# the lists of keys, and the capture of error and debugging output.
#
# Added by Claude under the guidance of Michael McClennen.
#
# As in those files, each check is made both normally and in invert mode, where it
# must give the opposite result. The checks that report a passing test with a label
# are also run inside 'intercept', so that the label can be examined.
#

use strict;

use lib 't', '../lib', 'lib';
use Test::More tests => 10;
use Test2::API qw(intercept);

use ETBasicTest;
use EditTester qw(ok_new_edt last_edt invert_mode capture_mode captured_output
		  ok_captured_output ok_no_captured_output clear_captured_output
		  ok_can_proceed ok_cannot_proceed ok_has_error ok_has_warning
		  ok_only_conditions ok_only_errors ok_only_warnings
		  diag_errors diag_warnings ok_eval clear_table ok_commit
		  ok_result ok_has_action);


# Establish an EditTester instance.

$DB::single = 1;

my $T = EditTester->new('ETBasicTest', 'EDT_TEST');


# Run the specified code, capturing the tests it makes rather than reporting them, and
# return the names of the tests that passed and the number that failed.

sub outcome {
    
    my ($code) = @_;
    
    my $events = intercept { $code->() };
    my @ok = grep { $_->isa('Test2::Event::Ok') } $events->event_list;
    
    return ([ map { $_->name } grep { $_->pass } @ok ], scalar(grep { ! $_->pass } @ok));
}


# Check ok_can_proceed and ok_cannot_proceed.

subtest 'can proceed' => sub {
    
    capture_mode(1);
    clear_captured_output;
    
    my $edt = ok_new_edt;
    
    ok_can_proceed( "a new transaction can proceed" );
    ok_no_captured_output;
    
    invert_mode(1);
    
    ok_cannot_proceed( "inverted: ok_cannot_proceed fails" );
    
    invert_mode(0);
    
    $edt->add_condition('main', 'E_EXECUTE', 'foobar');
    
    ok_cannot_proceed( "a transaction with an error cannot proceed" );
    ok_cannot_proceed( $edt, "with the transaction given" );
    
    invert_mode(1);
    
    ok_can_proceed( "inverted: ok_can_proceed fails" );
    ok_captured_output( qr/transaction status/, "inverted: diag transaction status" );
    ok_captured_output( qr/E_EXECUTE/, "inverted: diag errors" );
    
    invert_mode(0);
    capture_mode(0);
    clear_captured_output;
};


# Check the selection of conditions.

subtest 'conditions' => sub {
    
    my $edt = ok_new_edt;
    
    $edt->add_condition('main', 'W_EXECUTE', 'main warning');
    $edt->_test_action('insert', 'EDT_TEST', { string_req => 'abc' });
    $edt->add_condition('E_FORMAT', 'string_req', 'action error');
    $edt->add_condition('W_PARAM', 'action warning');
    
    is( scalar($T->conditions('all')), 3, "all conditions" );
    is( scalar($T->conditions), 2, "the conditions of the latest action by default" );
    is( scalar($T->conditions('main')), 1, "the conditions not associated with an action" );
    is( scalar($T->conditions('all', 'errors')), 1, "the errors" );
    is( scalar($T->conditions('all', 'warnings')), 2, "the warnings" );
    is( scalar($T->conditions('all', 'W_PARAM')), 1, "the conditions with a code" );
    is( scalar($T->conditions('all', qr/warning/)), 2, "the conditions matching a regexp" );
    is( scalar($T->conditions($edt, '&#1', 'errors')), 1, "the errors of an action, with the transaction given" );
};


# Check ok_has_error and ok_has_warning.

subtest 'has error, has warning' => sub {
    
    capture_mode(1);
    clear_captured_output;
    
    my $edt = ok_new_edt;
    
    $edt->_test_action('insert', 'EDT_TEST', { string_req => 'abc' });
    $edt->add_condition('E_FORMAT', 'string_req', 'foobar');
    $edt->add_condition('W_PARAM', 'biffbaff');
    
    ok_has_error( "the action has an error" );
    ok_has_error( 'E_FORMAT', "with the code" );
    ok_has_error( qr/foobar/, "matching a regexp" );
    ok_has_warning( "the action has a warning" );
    ok_has_warning( 'W_PARAM', "with the code" );
    ok_no_captured_output;
    
    invert_mode(1);
    
    ok_has_error( 'E_EXECUTE', "inverted: ok_has_error with another code" );
    ok_has_error( qr/biffbaff/, "inverted: ok_has_error does not match a warning" );
    ok_has_warning( 'W_EXECUTE', "inverted: ok_has_warning with another code" );
    ok_has_warning( qr/foobar/, "inverted: ok_has_warning does not match an error" );
    
    invert_mode(0);
    capture_mode(0);
    clear_captured_output;
};


# Check ok_only_conditions, ok_only_errors, and ok_only_warnings. A passing check had no
# label.

subtest 'only conditions' => sub {
    
    capture_mode(1);
    clear_captured_output;
    
    my $edt = ok_new_edt;
    
    $edt->_test_action('insert', 'EDT_TEST', { string_req => 'abc' });
    $edt->add_condition('E_FORMAT', 'string_req', 'foobar');
    $edt->add_condition('E_FORMAT', 'string_req', 'foobaz');
    $edt->add_condition('W_PARAM', 'biffbaff');
    
    ok_only_errors( qr/fooba/, "every error matches" );
    ok_only_warnings( 'W_PARAM', "every warning matches" );
    ok_only_conditions( qr/fooba|biffbaff/, "every condition matches" );
    ok_only_conditions( 'errors', 'E_FORMAT', "every error matches, with the type given" );
    ok_no_captured_output;
    
    invert_mode(1);
    
    ok_only_errors( qr/foobar/, "inverted: ok_only_errors with one not matching" );
    ok_captured_output( qr/foobaz/, "inverted: diag the error not matching" );
    clear_captured_output;
    ok_only_conditions( 'E_FORMAT', "inverted: ok_only_conditions with a warning not matching" );
    ok_captured_output( qr/biffbaff/, "inverted: diag the warning not matching" );
    clear_captured_output;
    ok_only_errors( '&#2', qr/./, "inverted: ok_only_errors with an action not found" );
    ok_captured_output( qr/No action matching/, "inverted: diag no action" );
    
    invert_mode(0);
    capture_mode(0);
    clear_captured_output;
    
    my ($passed, $failed) = outcome(sub { ok_only_errors( qr/fooba/, "the label" ) });
    
    is_deeply( $passed, [ "the label" ], "a passing check has its label" );
    
    ($passed, $failed) = outcome(sub { ok_only_warnings( 'W_PARAM' ) });
    
    is_deeply( $passed, [ "all warnings on latest action match the filter" ],
	       "or the default label" );
    is( $failed, 0, "and nothing fails" );
};


# Check ok_result, which is a synonym for ok_diag.

subtest 'ok_result' => sub {
    
    capture_mode(1);
    clear_captured_output;
    
    my $edt = ok_new_edt;
    
    $edt->add_condition('main', 'E_EXECUTE', 'foobar');
    
    ok_result( 1, "a true value passes" );
    ok_no_captured_output;
    
    invert_mode(1);
    
    ok_result( 0, 'all', "inverted: a false value fails" );
    ok_captured_output( qr/foobar/, "inverted: diag the conditions" );
    
    invert_mode(0);
    capture_mode(0);
    clear_captured_output;
};


# Check diag_errors and diag_warnings, which list only the conditions of their type.

subtest 'diag errors, diag warnings' => sub {
    
    capture_mode(1);
    clear_captured_output;
    
    my $edt = ok_new_edt;
    
    $edt->_test_action('insert', 'EDT_TEST', { string_req => 'abc' });
    $edt->add_condition('E_FORMAT', 'string_req', 'foobar');
    $edt->add_condition('W_PARAM', 'biffbaff');
    
    diag_errors;
    
    ok_captured_output( qr/foobar/, "diag_errors lists the errors" );
    unlike( captured_output(), qr/biffbaff/, "and not the warnings" );
    
    clear_captured_output;
    
    diag_warnings;
    
    ok_captured_output( qr/biffbaff/, "diag_warnings lists the warnings" );
    unlike( captured_output(), qr/foobar/, "and not the errors" );
    
    capture_mode(0);
    clear_captured_output;
};


# Check ok_has_action.

subtest 'ok_has_action' => sub {
    
    capture_mode(1);
    clear_captured_output;
    
    my $edt = ok_new_edt;
    
    $edt->_test_action('insert', 'EDT_TEST', { string_req => 'abc' });
    $edt->add_condition('E_FORMAT', 'string_req', 'foobar');
    
    ok_has_action( "the latest action is present" );
    ok_has_action( '&#1', "the action is present, though it has an error" );
    $T->ok_has_action( '&#1', "or called as a method" );
    ok_no_captured_output;
    
    invert_mode(1);
    
    ok_has_action( '&#2', "inverted: an action that does not exist" );
    ok_captured_output( qr/No matching action/, "inverted: diag no action" );
    
    invert_mode(0);
    capture_mode(0);
    clear_captured_output;
};


# Check the lists of keys, which must be those of the transaction.

subtest 'keys' => sub {
    
    clear_table;
    
    my $edt = ok_new_edt;
    
    $edt->insert_record({ string_req => 'first' });
    $edt->insert_record({ string_req => 'second' });
    $edt->insert_record({ string_req => 'third' });
    
    ok_commit || return;
    
    my @inserted = $T->inserted_keys;
    
    is( scalar(@inserted), 3, "inserted_keys gives the keys" );
    is_deeply( \@inserted, [ $edt->inserted_keys ], "the same as the transaction" );
    
    my $second = ok_new_edt;
    
    $second->update_record({ _primary => $inserted[0], string_req => 'updated' });
    $second->replace_record({ _primary => $inserted[1], string_req => 'replaced' });
    $second->delete_record($inserted[2]);
    
    ok_commit || return;
    
    is_deeply( [ $T->updated_keys ], [ $inserted[0] ], "updated_keys gives the key" );
    is_deeply( [ $T->replaced_keys ], [ $inserted[1] ], "replaced_keys gives the key" );
    is_deeply( [ $T->deleted_keys ], [ $inserted[2] ], "deleted_keys gives the key" );
    is_deeply( [ $T->inserted_keys ], [ ], "and inserted_keys gives none" );
    is_deeply( [ $T->inserted_keys($edt) ], \@inserted, "the transaction may be given" );
};


# Check the capture of the error and debugging output of a transaction.

subtest 'error and debugging output' => sub {
    
    capture_mode(1);
    clear_captured_output;
    
    $T->error_line("an error line");
    $T->debug_line("a debug line");
    
    ok_captured_output( qr/an error line/, "error_line is captured" );
    ok_captured_output( qr/a debug line/, "and debug_line" );
    
    capture_mode(0);
    clear_captured_output;
    
    my $events = intercept { $T->debug_line("shown") };
    my @diag = grep { $_->isa('Test2::Event::Diag') } $events->event_list;
    
    ok( grep( { $_->message =~ /shown/ } @diag ), "without capture mode, debug_line is a diagnostic" );
};


# Check complete_test_table, which calls the class's 'complete_table_definition' method if
# it has one, and warns if not.

subtest 'complete_test_table' => sub {
    
    my $events = intercept { $T->complete_test_table('EDT_TEST') };
    my @diag = grep { $_->isa('Test2::Event::Diag') } $events->event_list;
    
    if ( ETBasicTest->can('complete_table_definition') )
    {
	ok( ! @diag, "the class completes the table definition" );
    }
    
    else
    {
	ok( grep( { $_->message =~ /complete_table_definition/ } @diag ),
	    "a class without the method gets a warning" );
    }
};
