# -*- mode: cperl -*-
#
# PBDB 1.2
# --------
#
# The purpose of this file is to test the operation /data1.2/config, which returns the
# values needed to interpret and enter the data: geographic cluster levels, taxonomic
# ranks, countries and continents, the vocabularies of collection fields, paleogeographic
# models, and the data entry preferences of the logged-in user.
#
# Added by Claude under the guidance of Michael McClennen.
#
# The subtest of preferences uses the test session data and changes the test database,
# and is skipped if the server is not in test mode. Each subtest fetches everything it
# needs, and does not depend on the others.

use strict;

use Test::More tests => 8;

use lib qw(lib ../lib t);

use Tester;
use CoreFunction qw(connectDB);
use YAML qw(LoadFile);


# For each value of 'show', the configuration section(s) it returns, as the values of the
# field 'config_section' with the 'pbdb' vocabulary.

my %SECTION = ( clusters => ['clu'], ranks => ['trn'], continents => ['con'],
		countries => ['cou'], lithologies => ['lth'], minorliths => ['mlt'],
		lithification => ['ltf'], lithadj => ['lta'], envs => ['env'], envtypes => ['evt'],
		tecs => ['tec'], collmet => ['cmt'], datemet => ['dmt'], colltype => ['ctp'],
		collcov => ['cov'], presmodes => ['prm'], resgroups => ['rsg'], museums => ['mus'],
		abundance => ['abu'], plant => ['plo'], pgmodels => ['pgm'] );

my @COLLBLOCK = qw(lth mlt ltf lta env tec cmt dmt cov ctp prm rsg mus abu plo);
my @LITHBLOCK = qw(lth mlt ltf lta);

# Start by creating an instance of the Tester class, with which to conduct the
# following tests.

my $T = Tester->new({ prefix => 'data1.2' });

# Make sure that the test server is using the real session data. A test file run earlier
# may have left the test session data enabled. A server that is not in test mode always
# uses the real session data.

my $test_mode = $T->test_mode_nocheck('session_data', 'disable');

BAIL_OUT("could not deselect test session data")
    unless $test_mode || $T->has_error_like(qr{not in test mode});


# Fetch the records for the specified value of 'show', in the 'pbdb' vocabulary, and
# return them. Also return a hash of the number of records in each section.

sub fetch_config {
    
    my ($show) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    my @r = $T->fetch_records("/config.json?show=$show&vocab=pbdb&limit=all", "show=$show",
			      { no_records_ok => 1 });
    my %count;
    $count{$_->{config_section}}++ foreach @r;
    
    return (\@r, \%count);
}


# Check that each value of 'show' returns its section, with no warning. 'collmet' and
# 'datemet' named blocks that were not defined, so that they gave only a warning.

subtest 'each section' => sub {
    
    foreach my $show ( sort keys %SECTION )
    {
	my ($r, $count) = fetch_config($show);
	
	is_deeply( [ sort keys %$count ], $SECTION{$show}, "show=$show gives its section" );
	ok( ! $T->get_warnings, "with no warning" ) ||
	    diag("    " . join('; ', $T->get_warnings));
    }
};


# Check the combined blocks. 'all' must give every section except the preferences, with
# the same records as the individual values. It left out the environment types, the
# coverage values, and the collection types.

subtest 'combined blocks' => sub {
    
    my ($all, $count) = fetch_config('all');
    
    my %expected;
    
    foreach my $show ( sort keys %SECTION )
    {
	my ($r, $c) = fetch_config($show);
	$expected{$_} = $c->{$_} foreach keys %$c;
    }
    
    is_deeply( $count, \%expected, "show=all gives every section, with the same records" );
    
    my ($cb, $cbcount) = fetch_config('collblock');
    my ($lb, $lbcount) = fetch_config('lithblock');
    
    is_deeply( [ sort keys %$cbcount ], [ sort @COLLBLOCK ], "show=collblock gives its sections" );
    is_deeply( [ sort keys %$lbcount ], [ sort @LITHBLOCK ], "show=lithblock gives its sections" );
    
    my ($two, $twocount) = fetch_config('countries,continents');
    
    is_deeply( [ sort keys %$twocount ], [ 'con', 'cou' ], "two values give both sections" );
};


# Check the geographic cluster levels and the taxonomic ranks.

subtest 'clusters and ranks' => sub {
    
    my ($clusters) = fetch_config('clusters');
    
    ok( @$clusters, "there are cluster levels" ) || return;
    is_deeply( [ map { $_->{cluster_level} } @$clusters ], [ 1..@$clusters ],
	       "the levels are numbered from 1" );
    
    my @wrong = grep { ! $_->{degrees} || abs(90 / $_->{degrees} - int(90 / $_->{degrees} + 0.5)) > 1e-6 ||
			   ! $_->{count} || ! $_->{max_colls} } @$clusters;
    
    ok( ! @wrong, "each level has a width that divides 90, a count, and a maximum" );
    ok( ! grep( { $clusters->[$_]{degrees} >= $clusters->[$_-1]{degrees} } 1..$#$clusters ),
	"each level is finer than the one above" );
    
    my ($ranks) = fetch_config('ranks');
    my %code = map { $_->{taxonomic_rank} => $_->{rank_code} } @$ranks;
    
    is( $code{genus}, 5, "the rank code of genus is 5" );
    is( $code{species}, 3, "and of species, 3" );
    is( $code{family}, 9, "and of family, 9" );
};


# Check the countries and continents.

subtest 'countries and continents' => sub {
    
    my ($countries) = fetch_config('countries');
    my ($continents) = fetch_config('continents');
    
    my %continent = map { $_->{continent_code} => 1 } @$continents;
    
    ok( @$countries > 200 && @$continents > 5, "there are countries and continents" );
    ok( ! grep( { $_->{country_code} !~ /^[A-Z][A-Z0-9]$/ } @$countries ),
	"every country has a two-character code" );
    # The ocean basins (O1 to O7) have no continent.
    
    ok( ! grep( { $_->{country_code} !~ /^O\d$/ && ! $continent{$_->{continent}} } @$countries ),
	"and every country but the ocean basins has a continent that is listed" );
    
    my %cc;
    $cc{$_->{country_code}}++ foreach @$countries;
    
    ok( ! grep( { $_ > 1 } values %cc ), "each code is listed once" );
};


# Check the vocabularies of collection fields. The lists include dividers ('--' or
# '-- Label --') for menus.

subtest 'collection vocabularies' => sub {
    
    my ($liths) = fetch_config('lithologies');
    
    ok( grep( { $_->{lithology} eq 'sandstone' } @$liths ), "the lithologies include sandstone" );
    ok( ! grep( { $_->{lithology} !~ /^-/ && $_->{lithology} ne 'not reported' && ! $_->{lith_type} }
		@$liths ), "each lithology has a type" );
    
    my ($envs) = fetch_config('envs');
    
    ok( grep( { $_->{environment} =~ /^-- / } @$envs ), "the environments include labeled dividers" );
    
    my ($covs) = fetch_config('collcov');
    
    ok( ! grep( { ! $_->{cov_label} } @$covs ), "each coverage value has a label" );
    
    my ($models) = fetch_config('pgmodels');
    
    ok( grep( { $_->{code} eq 'gplates' } @$models ), "the paleogeographic models include gplates" );
    ok( ! grep( { ! $_->{label} || ! $_->{description} } @$models ), "each has a label and description" );
};


# Check the data entry preferences, with the test session data. The preferences are
# given for an active session only; those of an expired session were returned.

subtest 'preferences' => sub {
    
    my ($none) = fetch_config('prefs');
    
    is( scalar(@$none), 0, "without a login, there are no preferences" );
    
    my $test_mode = $T->test_mode_nocheck('session_data', 'enable');
    
    SKIP: {
	skip "the server is not in test mode", 1 unless $test_mode;
	
	my $test_db = LoadFile('config.yml')->{test_db};
	my $dbh = connectDB('config.yml');
	my $EXPIRED = 'SESSION-EXPIRED-CONFIG';
	
	my ($old) = $dbh->selectrow_array("SELECT preferences FROM $test_db.person
					   WHERE person_no = 39997");
	
	$dbh->do("UPDATE $test_db.person SET preferences = 'abundances -:- formation=Morrison'
		  WHERE person_no = 39997");
	$dbh->do("DELETE FROM $test_db.session_data WHERE session_id = '$EXPIRED'");
	$dbh->do("INSERT INTO $test_db.session_data (session_id, user_id, authorizer_no,
			enterer_no, role, superuser, expire_days, record_date)
		  SELECT '$EXPIRED', user_id, authorizer_no, enterer_no, role, superuser, 1,
			now() - interval 2 day
		  FROM $test_db.session_data WHERE session_id = 'SESSION-ENTERER'");
	
	$T->set_cookie('session_id', 'SESSION-ENTERER');
	
	my ($prefs) = fetch_config('prefs');
	my %pref = map { $_->{preference} => $_->{value} } @$prefs;
	
	is_deeply( \%pref, { abundances => 'true', formation => 'Morrison' },
		   "with a login, the preferences are given" );
	
	$T->set_cookie('session_id', $EXPIRED);
	
	my ($expired) = fetch_config('prefs');
	
	is( scalar(@$expired), 0, "with an expired session, there are none" );
	
	$T->set_cookie('session_id', '');
	
	$dbh->do("DELETE FROM $test_db.session_data WHERE session_id = '$EXPIRED'");
	$dbh->do("UPDATE $test_db.person SET preferences = " . $dbh->quote($old) .
		 " WHERE person_no = 39997");
	
	$T->test_mode('session_data', 'disable');
    }
};


# Check limit, offset, the formats, and a bad value.

subtest 'limit, offset, formats, bad values' => sub {
    
    my ($all) = fetch_config('countries');
    
    my @limited = $T->fetch_records("/config.json?show=countries&limit=5&vocab=pbdb", "limit");
    my @offset = $T->fetch_records("/config.json?show=countries&limit=5&offset=5&vocab=pbdb",
				   "offset");
    
    is_deeply( \@limited, [ @$all[0..4] ], "limit=5 gives the first five" );
    is_deeply( \@offset, [ @$all[5..9] ], "offset=5 skips them" );
    
    my @txt = $T->fetch_records("/config.txt?show=countries&limit=all", "txt");
    
    is_deeply( [ map { $_->{country_code} } @txt ], [ map { $_->{country_code} } @$all ],
	       "txt gives the same records as json" );
    
    # A bad value of a list parameter gets a warning.
    
    $T->fetch_nocheck("/config.json?show=foo", "bad value");
    
    $T->ok_warning_like(qr{show}, "a bad value of 'show' gets a warning");
};
