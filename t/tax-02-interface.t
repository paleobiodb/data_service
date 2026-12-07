# -*- mode: cperl -*-
#
# PBDB LIB Taxonomy.pm
# --------------------
#
# The purpose of this file is to test the interface of Taxonomy.pm when it is called
# directly: the identifiers it accepts, the records and fields it returns, the 'return'
# and 'count' options, warnings, and the errors for bad arguments. What the queries
# select is tested through the API, by the files pd1-1* and pd2-1*.
#
# Added by Claude under the guidance of Michael McClennen, to replace tax-02-list.t,
# tax-03-resolve.t, tax-04-related.t and tax-05-refop.t, which were written for an
# older version of Taxonomy.pm.
#
# These tests run against the live data, so they compare the results of different calls
# rather than checking exact counts.

use strict;

use lib 'lib';

use Test::More tests => 6;

use CoreFunction qw(connectDB);
use Taxonomy;


# Use the following values in the tests. If these ever become unsuitable, they can be
# replaced with other values here.

my $FAMILY_ID = 41189;			# Canidae, a family with many genera
my $GENUS_ID = 41198;			# Canis, a genus with many references and opinions
my $OTHER_ID = 69296;			# Dascillidae, another family
my $GENUS_NAME = 'Canis';
my $BAD_NAME = 'Xyzzyus fooi';		# a name that is not in the database

my @SIMPLE_FIELDS = qw(taxon_no orig_no taxon_name taxon_rank status accepted_no
		       immpar_no senpar_no lft rgt);
my @DATA_FIELDS = (@SIMPLE_FIELDS, qw(common_name is_extant n_occs reference_no));
my @REF_FIELDS = qw(reference_no ref_type r_al1 r_pubyr r_reftitle r_pubtitle r_editor);
my @OPINION_FIELDS = qw(opinion_no opinion_type orig_no child_name parent_no status
			reference_no author pubyr);


# Start by connecting to the database and creating a Taxonomy object.

my ($dbh, $taxonomy);

eval {
    $dbh = connectDB("config.yml");
    $taxonomy = Taxonomy->new($dbh, 'taxon_trees');
};

unless ( ok( defined $dbh && defined $taxonomy, "dbh acquired and taxonomy created" ) )
{
    diag("message was: $@");
    BAIL_OUT;
}


# Check the forms of identifier that the query methods accept: a number, a string of
# numbers separated by commas, an array of numbers, and the records that a query
# returned.

subtest 'identifiers' => sub {
    
    my ($by_number) = $taxonomy->list_taxa_simple($FAMILY_ID);
    
    ok( ref $by_number eq 'PBDB::Taxon', "a number gives a PBDB::Taxon record" ) || return;
    is( $by_number->{orig_no}, $FAMILY_ID, "for that taxon" );
    
    my @by_string = $taxonomy->list_taxa_simple("$FAMILY_ID,$OTHER_ID");
    my @by_array = $taxonomy->list_taxa_simple([$FAMILY_ID, $OTHER_ID]);
    
    is_deeply( [ sort map { $_->{orig_no} } @by_string ], [ sort ($FAMILY_ID, $OTHER_ID) ],
	       "a string of numbers gives each taxon" );
    is_deeply( \@by_array, \@by_string, "an array of numbers gives the same" );
    
    my @parents = $taxonomy->list_taxa('all_parents', $FAMILY_ID);
    my @from_record = $taxonomy->list_taxa('all_parents', [$by_number]);
    
    ok( @parents > 5, "all_parents gives the classification" );
    is_deeply( [ map { $_->{orig_no} } @from_record ], [ map { $_->{orig_no} } @parents ],
	       "a record that a query returned can be passed back as an identifier" );
    
    my @none = $taxonomy->list_taxa_simple([]);
    
    is( scalar(@none), 0, "an empty list gives no records" );
};


# Check the records and their fields: taxa with the field sets 'SIMPLE' (the default)
# and 'DATA', references, and opinions.

subtest 'records' => sub {
    
    my ($simple) = $taxonomy->list_taxa_simple($GENUS_ID);
    my ($data) = $taxonomy->list_taxa_simple($GENUS_ID, { fields => 'DATA' });
    
    ok( $simple && $data, "records are found" ) || return;
    
    my @missing = grep { ! exists $simple->{$_} } @SIMPLE_FIELDS;
    ok( ! @missing, "the default fields are given" ) || diag("    missing: @missing");
    
    @missing = grep { ! exists $data->{$_} } @DATA_FIELDS;
    ok( ! @missing, "'DATA' gives more fields" ) || diag("    missing: @missing");
    
    is( $data->{taxon_name}, $GENUS_NAME, "with the taxon name" );
    
    my @refs = $taxonomy->list_associated('current', $GENUS_ID, { record_type => 'refs' });
    
    ok( @refs, "list_associated gives references" ) || return;
    ok( ! grep( { ref $_ ne 'PBDB::Reference' } @refs ), "as PBDB::Reference records" );
    
    @missing = grep { my $f = $_; ! grep { exists $_->{$f} } @refs } @REF_FIELDS;
    ok( ! @missing, "with the reference fields" ) || diag("    missing: @missing");
    
    my @ops = $taxonomy->list_associated('current', $GENUS_ID, { record_type => 'opinions' });
    
    ok( @ops, "list_associated gives opinions" ) || return;
    
    @missing = grep { ! exists $ops[0]{$_} } @OPINION_FIELDS;
    ok( ! @missing, "with the opinion fields" ) || diag("    missing: @missing");
    
    my @one = $taxonomy->list_opinions($ops[0]{opinion_no});
    
    is( scalar(@one), 1, "list_opinions gives one opinion by identifier" );
    is( $one[0]{opinion_no}, $ops[0]{opinion_no}, "the one asked for" );
};


# Check the options 'return' and 'count', and that list_subtree gives the same taxa as
# list_taxa with 'all_children'.

subtest 'return and count' => sub {
    
    my @children = $taxonomy->list_taxa('children', $FAMILY_ID);
    my @ids = $taxonomy->list_taxa('children', $FAMILY_ID, { return => 'id' });
    my $listref = $taxonomy->list_taxa('children', $FAMILY_ID, { return => 'listref' });
    
    ok( @children > 3, "children are found" ) || return;
    is_deeply( [ sort @ids ], [ sort map { $_->{orig_no} } @children ],
	       "return => 'id' gives their identifiers" );
    is_deeply( $listref, \@children, "return => 'listref' gives the same records" );
    
    my @limited = $taxonomy->list_taxa('children', $FAMILY_ID, { count => 1, limit => 3 });
    
    is( scalar(@limited), 3, "limit gives that many records" );
    is( $taxonomy->last_rowcount, scalar(@children), "count gives the number found" );
    
    my @subtree = $taxonomy->list_subtree($FAMILY_ID);
    my @all = $taxonomy->list_taxa('all_children', $FAMILY_ID);
    
    ok( @subtree > @children, "list_subtree gives the whole subtree" );
    is_deeply( [ sort map { $_->{orig_no} } @subtree ], [ sort map { $_->{orig_no} } @all ],
	       "the same taxa as all_children" );
};


# Check the warnings: a name that is not found gets one, which the next query clears.

subtest 'warnings' => sub {
    
    my @found = $taxonomy->resolve_names("$GENUS_NAME, $BAD_NAME");
    
    is( scalar(@found), 1, "resolve_names finds the known name" );
    is( $found[0]{taxon_name}, $GENUS_NAME, "which is the one asked for" );
    ok( $taxonomy->has_warning('W_NO_MATCH'), "the unknown name gets the warning W_NO_MATCH" );
    
    my @warnings = $taxonomy->list_warnings;
    
    ok( grep( { /\Q$BAD_NAME\E/ } @warnings ), "list_warnings gives a message naming it" );
    
    $taxonomy->resolve_names($GENUS_NAME);
    
    ok( ! $taxonomy->list_warnings && ! $taxonomy->has_warning('W_NO_MATCH'),
	"the next query clears the warnings" );
};


# Check that bad arguments get an error naming the problem.

subtest 'bad arguments' => sub {
    
    my @CASES = ( [ sub { $taxonomy->list_taxa_simple($GENUS_ID, { foo => 1 }) },
		    qr{invalid option 'foo'}, "an unknown option" ],
		  [ sub { $taxonomy->list_taxa_simple($GENUS_ID, 'foo') },
		    qr{must be a hashref}, "options that are not a hash" ],
		  [ sub { $taxonomy->list_taxa('children', $FAMILY_ID, { fields => 'NOSUCH' }) },
		    qr{unknown field specifier 'NOSUCH'}, "an unknown field set" ],
		  [ sub { $taxonomy->list_taxa('nosuch', $FAMILY_ID) },
		    qr{invalid relationship 'nosuch'}, "an unknown relationship" ],
		  [ sub { $taxonomy->list_associated('current', $GENUS_ID, { record_type => 'foo' }) },
		    qr{bad value 'foo' for 'record_type'}, "an unknown record type" ],
		  [ sub { $taxonomy->resolve_names($GENUS_NAME, { bar => 1 }) },
		    qr{invalid option 'bar'}, "an unknown option for resolve_names" ] );
    
    foreach my $case ( @CASES )
    {
	my ($call, $pattern, $label) = @$case;
	
	eval { $call->() };
	
	like( $@, $pattern, "$label gets an error" );
    }
};
