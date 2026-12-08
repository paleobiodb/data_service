#!/usr/bin/env perl
#
# update_records.pl
# 
# Update various problems with PBDB records.
#
# Written by: Michael McClennen
# Created: 2026-08-06
# Derived from: update_unicode.pl

use strict;

use lib 'lib';
use feature 'say';

use CoreFunction qw(loadConfig configData connectDB);
use TableDefs qw(%TABLE);
use CoreTableDefs;
use DBQuery qw(DBHashQuery DBRowQuery DBCommand DBInsert);
use MatrixBase qw(updateOccurrenceMatrix updateOccurrenceMatrixReids
		  deleteFromOccurrenceMatrix deleteReidsFromOccurrenceMatrix
		  updateOccurrenceCounts);
use OccurrenceBase qw(defaultSpeciesName);

use Getopt::Long qw(:config bundling no_auto_abbrev permute);
use Encode qw(encode_utf8);
use Term::ReadLine;

use PBDBEdit;
use ReferenceEdit;


# Read the configuration file, and open a database connection.

# [Changed by Claude under the guidance of Michael McClennen: added --dry-run, which lists
# the changes an update would make without making them. Only the updates in %DRY_RUN
# below support it.]

my ($opt_quiet, $opt_verbose,  $opt_force, $opt_debug, $opt_help, $opt_dry_run);
my ($opt_config);

GetOptions("quiet|q" => \$opt_quiet,
	   "verbose|v" => \$opt_verbose,
	   "config|f" => \$opt_config,
	   "force" => \$opt_force,
	   "help|h" => \$opt_help,
	   "dry-run|n" => \$opt_dry_run,
	   "debug|D" => \$opt_debug) or die;

loadConfig($opt_config);

my $dbconf = configData('Database');

# Adjust settings depending upon whether we are running inside the 'pbapi' container or
# on the outside.
#
# [Changed by Claude under the guidance of Michael McClennen: this is decided by the file
# /.dockerenv, which Docker creates in every container. It was decided by $ENV{PWD}, which
# is set only by a shell, so the test failed when the script was run by 'docker exec'
# or 'pbdb exec'.]

if ( -e '/.dockerenv' )
{
    PBDBEdit->log_filename('./datalogs/datalog-DATE.sql');
}

else
{
    $dbconf->{host} = '127.0.0.1';
    PBDBEdit->log_filename('/var/paleobiodb/datalogs/datalog-DATE.sql');
}

our($pbdb) = connectDB($opt_config, 'pbdb');

die "Could not connect to database: $DBI::errstr\n" unless $pbdb;


# Determine which update to perform based on @ARGV.

# [Changed by Claude under the guidance of Michael McClennen: added 'empty-species',
# 'unnamed-occs', 'orphan-reids', 'name-suffixes', 'orphan-secrefs',
# 'person-dates', and 'person-roles'.]

our (%update_routine) = ( limestome => \&UpdateLimestome,
			  'eodp-taxa' => \&UpdateEODPTaxa,
			  'empty-species' => \&UpdateEmptySpecies,
			  'unnamed-occs' => \&DeleteUnnamedOccs,
			  'orphan-reids' => \&DeleteOrphanReids,
			  'name-suffixes' => \&UpdateNameSuffixes,
			  'orphan-secrefs' => \&DeleteOrphanSecondaryRefs,
			  'person-dates' => \&UpdatePersonDates,
			  'person-roles' => \&UpdatePersonRoles );

# The updates that support --dry-run. [Added by Claude under the guidance of Michael
# McClennen]

our (%DRY_RUN) = ( 'name-suffixes' => 1, 'orphan-secrefs' => 1, 'person-dates' => 1,
		   'person-roles' => 1 );

our (@do_update);

foreach my $update_name ( @ARGV )
{
    if ( $opt_dry_run && $update_routine{$update_name} && ! $DRY_RUN{$update_name} )
    {
	say "The update '$update_name' does not support --dry-run";
    }
    
    elsif ( $update_routine{$update_name} )
    {
	push @do_update, $update_name;
    }
    
    else
    {
	say "Unknown update '$update_name'";
    }
}

unless ( @do_update )
{
    say "Nothing to update.";
}


# A dry run makes no changes, so it needs no login. [Added by Claude under the guidance of
# Michael McClennen]

if ( $opt_dry_run )
{
    &ExecuteUpdates();
    exit;
}


# Authenticate to the database.

our ($authorizer_no) = $ENV{AUTHORIZER_NO};

unless ( $authorizer_no )
{
    print "What authorizer number shall be used for these updates? ";
    $authorizer_no = <STDIN>;
    $authorizer_no += 0;
}

unless ( $authorizer_no > 0 )
{
    die "Invalid authorizer_no '$authorizer_no'\n";
}

our ($session_id) = DBRowQuery($pbdb, "SELECT session_id FROM $TABLE{SESSION_DATA}
			WHERE authorizer_no = '$authorizer_no' ORDER BY record_date desc LIMIT 1");

unless ( $session_id )
{
    die "You must log in to the PBDB first.\n";
}

our $perms = Permissions->new($pbdb, $session_id) ||
    die "Could not establish permissions: $!\n";
    

# Make the selected updates, and exit.

&ExecuteUpdates();

exit;


sub ExecuteUpdates {

    foreach my $name ( @do_update )
    {
	&{$update_routine{$name}}();
    }
}


# UpdateLimestome ( )
#
# A few collection records list the formation 'Foraker Limestome' with an m instead of
# an n. This is an easily fixable mistake.

sub UpdateLimestome {

    say "\nUpdating collection records with formation 'Foraker Limesto>m<e'...";

    my $edt = PBDBEdit->new($pbdb, { permission => $perms, 
				     table => 'COLLECTION_DATA',
				     allows => ['FIXUP_MODE'] } );
    
    my $update_count = 0;
    
    my $rows = DBHashQuery($pbdb, <<~END_SQL);
	SELECT collection_no, formation FROM $TABLE{COLLECTION_DATA}
	WHERE formation = 'Foraker Limestome'
	END_SQL
    
    foreach my $row ( @$rows )
    {
	$row->{formation} = 'Foraker Limestone';
	$edt->update_record($row);
	$update_count++;
    }
    
    say "Generated $update_count update records.";
        
    $DB::single = 1;
    
    FinishUpdate($edt);
}


# UpdateEODPTaxa ( )
#
# This routine fixes the following problem: When the eODP dataset was originally
# compiled, most of the species had not yet been entered. So the taxon_no values mostly
# linked the occurrences to be uploaded to their genera, which had been entered. By the
# time the upload was actually done, Andrew McCoy had entered most or all of the
# species. But I (Michael McClennen) didn't know that, so I uploaded the original
# taxon_no values. This routine finds all occurrences whose identified name doesn't
# match the linked taxonomic name, and fixes them.

sub UpdateEODPTaxa {

    say "\nUpdating occurrence records (mostly from the eODP upload) with bad taxon links...\n";
    
    # Create an EditTransaction to do the updates.
    
    my $edt = PBDBEdit->new($pbdb, { permission => $perms,
				     table => 'OCCURRENCE_DATA',
				     allows => ['FIXUP_MODE'] } );
    
    my $eodp_count = 0;
    my $other_count = 0;
    
    # First do the simple case: fetch occurrences with no subgenus, no subspecies.
    
    my $rows1 = DBHashQuery($pbdb, <<~END_SQL);
	SELECT oc.occurrence_no, oc.upload, oc.genus_name, oc.species_name, a.taxon_name as current_name,
	  na.taxon_no, na.taxon_name
	FROM occurrences as oc
	  join authorities as a using (taxon_no)
	  join authorities as na on na.taxon_name = concat_ws(' ', oc.genus_name, oc.species_name)
	WHERE not(subgenus_name <> '') and not(subspecies_name <> '') and
	  a.taxon_name not like '%(%' and a.taxon_name <> concat_ws(' ', oc.genus_name, oc.species_name)
	END_SQL
    
    # Then fetch occurrences with a subspecies.
    
    my $rows2 = DBHashQuery($pbdb, <<~END_SQL);
	SELECT oc.occurrence_no, oc.upload, oc.genus_name, oc.species_name, oc.subspecies_name,
	  a.taxon_name as current_name, na.taxon_no, na.taxon_name
	FROM occurrences as oc
	  join authorities as a using (taxon_no)
	  join authorities as na on na.taxon_name =
		concat_ws(' ', oc.genus_name, oc.species_name, oc.subspecies_name)
	WHERE not(subgenus_name <> '') and subspecies_name <> '' and
	  a.taxon_name <> concat_ws(' ', oc.genus_name, oc.species_name, oc.subspecies_name)
	END_SQL
    
    # Then fetch occurrences with a subgenus.
    
    my $rows3 = DBHashQuery($pbdb, <<~END_SQL);
	SELECT oc.occurrence_no, oc.upload, oc.genus_name, oc.subgenus_name, oc.species_name,
	  a.taxon_name as current_name, na.taxon_no, na.taxon_name
	FROM occurrences as oc
	  join authorities as a using (taxon_no)
	  join authorities as na on na.taxon_name = concat_ws(' ', oc.genus_name,
		concat('(', oc.subgenus_name, ')'), oc.species_name)
	WHERE subgenus_name <> '' and not(subspecies_name <> '') and
	  a.taxon_name <> concat_ws(' ', oc.genus_name,
		concat('(', oc.subgenus_name, ')'), oc.species_name)
	END_SQL
    
    # Then fetch occurrences with a subgenus and a subspecies.
    
    my $rows4 = DBHashQuery($pbdb, <<~END_SQL);
	SELECT oc.occurrence_no, oc.upload, oc.genus_name, oc.subgenus_name, oc.species_name,
	  oc.subspecies_name, a.taxon_name as current_name, na.taxon_no, na.taxon_name
	FROM occurrences as oc
	  join authorities as a using (taxon_no)
	  join authorities as na on na.taxon_name = concat_ws(' ', oc.genus_name,
		concat('(', oc.subgenus_name, ')'), oc.species_name, oc.subspecies_name)
	WHERE subgenus_name <> '' and subspecies_name <> '' and
	  a.taxon_name <> concat_ws(' ', oc.genus_name, concat('(', oc.subgenus_name, ')'),
		oc.species_name, oc.subspecies_name)
	END_SQL
    
    # Do the updates.
    
    my @occurrence_nos;
    
    foreach my $row ( @$rows1, @$rows2, @$rows3, @$rows4 )
    {
	my $update = { occurrence_no => $row->{occurrence_no},
		       taxon_no => $row->{taxon_no} };
	
	$edt->update_record('OCCURRENCE_DATA', $update);
	
	push @occurrence_nos, $row->{occurrence_no};
	
	if ( $row->{upload} eq 'eODP' )
	{
	    $eodp_count++;
	}
	
	else
	{
	    $other_count++;
	}
    }
    
    say "    Generated $eodp_count eODP update records.";
    say "    Generated $other_count other update records.";
    
    $DB::single = 1;
    
    if ( FinishUpdate($edt) )
    {
	say "Updating occurrence matrix...";
	
	updateOccurrenceMatrix($pbdb, \@occurrence_nos);
	
	say "Done.";
    }
    
    # Now do a second pass and fix occurrences with a subspecies where the species was
    # entered but not the subspecies, where the occurrence links to the genus.
    
    my @occurrence_nos2;
    my $eodp_count2 = 0;
    my $other_count2 = 0;
    
    $edt = PBDBEdit->new($pbdb, { permission => $perms,
				  table => 'OCCURRENCE_DATA',
				  allows => ['FIXUP_MODE'] } );
    
    # First, occurrences without a subgenus.
    
    my $rows2a = DBHashQuery($pbdb, <<~END_SQL);
	SELECT oc.occurrence_no, oc.upload, oc.genus_name, oc.species_name, oc.subspecies_name,
	  a.taxon_name as current_name, na.taxon_no, na.taxon_name
	FROM occurrences as oc
	  join authorities as a using (taxon_no)
	  join authorities as na on na.taxon_name =
		concat_ws(' ', oc.genus_name, oc.species_name)
	WHERE not(subgenus_name <> '') and subspecies_name <> '' and
	  a.taxon_name <> concat_ws(' ', oc.genus_name, oc.species_name, oc.subspecies_name)
	END_SQL
    
    # Then fetch occurrences with a subgenus.
    
    my $rows4a = DBHashQuery($pbdb, <<~END_SQL);
	SELECT oc.occurrence_no, oc.upload, oc.genus_name, oc.subgenus_name, oc.species_name,
	  oc.subspecies_name, a.taxon_name as current_name, na.taxon_no, na.taxon_name
	FROM occurrences as oc
	  join authorities as a using (taxon_no)
	  join authorities as na on na.taxon_name = concat_ws(' ', oc.genus_name,
		concat('(', oc.subgenus_name, ')'), oc.species_name)
	WHERE subgenus_name <> '' and subspecies_name <> '' and a.taxon_no <> na.taxon_no and
	  a.taxon_name <> concat_ws(' ', oc.genus_name, concat('(', oc.subgenus_name, ')'),
		oc.species_name, oc.subspecies_name)
	END_SQL
    
    foreach my $row ( @$rows2a, @$rows4a )
    {
	my $update = { occurrence_no => $row->{occurrence_no},
		       taxon_no => $row->{taxon_no} };
	
	$edt->update_record('OCCURRENCE_DATA', $update);
	
	push @occurrence_nos2, $row->{occurrence_no};
	
	if ( $row->{upload} eq 'eODP' )
	{
	    $eodp_count2++;
	}
	
	else
	{
	    $other_count2++;
	}
    }
    
    say "    Generated $eodp_count2 eODP update records.";
    say "    Generated $other_count2 other update records.";
    
    $DB::single = 1;
    
    # [Changed by Claude under the guidance of Michael McClennen: the matrix is updated
    # for the occurrences of this pass, @occurrence_nos2. It was given @occurrence_nos,
    # those of the first pass.]
    
    if ( FinishUpdate($edt) )
    {
	say "Updating occurrence matrix...";
	
	updateOccurrenceMatrix($pbdb, \@occurrence_nos2);
	
	say "Done.";
    }
    
}

# UpdateEmptySpecies ( )
#
# [Added by Claude under the guidance of Michael McClennen.] Some occurrences and
# reidentifications were entered with an empty species name. A name without a species is
# now stored with the species name 'sp.' if it is linked to a genus or subgenus, or to no
# taxon, and 'indet.' if it is linked to a taxon above the genus level. This routine gives
# the existing records the species name they would have been given. Records whose genus
# is informal, which have no genus name at all, or whose collection does not exist are
# left alone; the latter two are listed. [Changed by Claude under the guidance of Michael
# McClennen: records whose collection does not exist are skipped.]
# A record whose subspecies name is 'indet' and which has no species name gets the species
# name 'indet.' and an empty subspecies name.

sub UpdateEmptySpecies {

    say "\nUpdating occurrence and reidentification records with an empty species name...\n";
    
    my $edt = PBDBEdit->new($pbdb, { permission => $perms,
				     table => 'OCCURRENCE_DATA',
				     allows => ['FIXUP_MODE'] } );
    
    my (@occurrence_nos, @reid_nos, %count);
    
    foreach my $table ( 'OCCURRENCE_DATA', 'REID_DATA' )
    {
	my $key = $table eq 'OCCURRENCE_DATA' ? 'occurrence_no' : 'reid_no';
	
	# The collection of each record is joined, so that a record whose collection does
	# not exist can be skipped. Such an update would get E_NOT_FOUND, which would make
	# the whole transaction fail. [Added by Claude under the guidance of Michael
	# McClennen]
	
	my $rows = DBHashQuery($pbdb, <<~END_SQL);
	    SELECT r.$key, r.genus_name, r.genus_reso, r.subspecies_name, r.taxon_no,
	           r.collection_no, c.collection_no as coll_found
	    FROM $TABLE{$table} as r
	        LEFT JOIN $TABLE{COLLECTION_DATA} as c using (collection_no)
	    WHERE (r.species_name = '' or r.species_name is null) and
	      coalesce(r.genus_reso, '') <> 'informal'
	    ORDER BY r.$key
	    END_SQL
	
	foreach my $row ( @$rows )
	{
	    my $record_no = $row->{$key};
	    
	    # A record with no genus name has no name at all, so it is left alone.
	    
	    unless ( defined $row->{genus_name} && $row->{genus_name} ne '' )
	    {
		say "    Skipped $key $record_no, which has no genus name.";
		$count{$table}{skipped}++;
		next;
	    }
	    
	    # A record whose collection does not exist is left alone, and listed. [Added by
	    # Claude under the guidance of Michael McClennen]
	    
	    unless ( $row->{coll_found} )
	    {
		say "    Skipped $key $record_no, whose collection " .
		    "'$row->{collection_no}' does not exist.";
		$count{$table}{skipped}++;
		next;
	    }
	    
	    my $update = { $key => $record_no };
	    
	    # A subspecies name of 'indet' was put in the wrong field. Any other subspecies
	    # name without a species is left for someone to look at.
	    
	    if ( defined $row->{subspecies_name} && $row->{subspecies_name} ne '' )
	    {
		if ( $row->{subspecies_name} =~ /^indet[.]?$/ )
		{
		    $update->{species_name} = 'indet.';
		    $update->{subspecies_name} = '';
		}
		
		else
		{
		    say "    Skipped $key $record_no, which has the subspecies name " .
			"'$row->{subspecies_name}' and no species name.";
		    $count{$table}{skipped}++;
		    next;
		}
	    }
	    
	    else
	    {
		$update->{species_name} = defaultSpeciesName($pbdb, $row->{taxon_no});
	    }
	    
	    $edt->update_record($table, $update);
	    
	    $count{$table}{$update->{species_name}}++;
	    
	    if ( $table eq 'OCCURRENCE_DATA' )
	    {
		push @occurrence_nos, $record_no;
	    }
	    
	    else
	    {
		push @reid_nos, $record_no;
	    }
	}
	
	my $label = $table eq 'OCCURRENCE_DATA' ? 'occurrence' : 'reidentification';
	
	say sprintf("    Generated %d $label update records with 'sp.', %d with 'indet.'.",
		    $count{$table}{'sp.'} || 0, $count{$table}{'indet.'} || 0);
	say sprintf("    Skipped %d ${label}s.", $count{$table}{skipped})
	    if $count{$table}{skipped};
    }
    
    $DB::single = 1;
    
    if ( FinishUpdate($edt) )
    {
	say "Updating occurrence matrix...";
	
	updateOccurrenceMatrix($pbdb, \@occurrence_nos) if @occurrence_nos;
	updateOccurrenceMatrixReids($pbdb, \@reid_nos) if @reid_nos;
	
	say "Done.";
    }
}


# DeleteUnnamedOccs ( )
#
# [Added by Claude under the guidance of Michael McClennen.] A few old occurrences have
# nothing in any of the name fields and are not linked to any taxon, so they hold no
# identification at all. Some of them are not even in a collection. This routine deletes
# them, except for any that have reidentifications or specimens, which are listed instead.

sub DeleteUnnamedOccs {

    say "\nDeleting occurrence records with nothing in any name field...\n";
    
    my $edt = PBDBEdit->new($pbdb, { permission => $perms,
				     table => 'OCCURRENCE_DATA',
				     allows => ['FIXUP_MODE'] } );
    
    my $rows = DBHashQuery($pbdb, <<~END_SQL);
	SELECT oc.occurrence_no, oc.collection_no, oc.reference_no,
	  exists (SELECT 1 FROM $TABLE{REID_DATA} as re
		  WHERE re.occurrence_no = oc.occurrence_no) as has_reid,
	  exists (SELECT 1 FROM $TABLE{SPECIMEN_DATA} as sp
		  WHERE sp.occurrence_no = oc.occurrence_no) as has_spec
	FROM $TABLE{OCCURRENCE_DATA} as oc
	WHERE coalesce(oc.genus_name, '') = '' and coalesce(oc.subgenus_name, '') = '' and
	  coalesce(oc.species_name, '') = '' and coalesce(oc.subspecies_name, '') = '' and
	  coalesce(oc.taxon_no, 0) = 0
	ORDER BY oc.occurrence_no
	END_SQL
    
    my (@occurrence_nos, %collection_nos, $skip_count);
    
    foreach my $row ( @$rows )
    {
	my $occurrence_no = $row->{occurrence_no};
	
	if ( $row->{has_reid} || $row->{has_spec} )
	{
	    say "    Skipped occurrence_no $occurrence_no, which has " .
		($row->{has_reid} ? "reidentifications" : "specimens") . ".";
	    $skip_count++;
	    next;
	}
	
	say "    Deleting occurrence_no $occurrence_no (collection_no $row->{collection_no}, " .
	    "reference_no $row->{reference_no})" if $opt_verbose;
	
	$edt->delete_record('OCCURRENCE_DATA', $occurrence_no);
	
	push @occurrence_nos, $occurrence_no;
	$collection_nos{$row->{collection_no}} = 1 if $row->{collection_no};
    }
    
    say "    Generated " . scalar(@occurrence_nos) . " delete records.";
    say "    Skipped $skip_count occurrences." if $skip_count;
    
    $DB::single = 1;
    
    if ( FinishUpdate($edt) )
    {
	say "Updating occurrence matrix and occurrence counts...";
	
	deleteFromOccurrenceMatrix($pbdb, \@occurrence_nos) if @occurrence_nos;
	updateOccurrenceCounts($pbdb, [ sort { $a <=> $b } keys %collection_nos ])
	    if %collection_nos;
	
	say "Done.";
    }
}


# DeleteOrphanReids ( )
#
# [Added by Claude under the guidance of Michael McClennen.] A few reidentifications
# belong to occurrences that were deleted without them. They cannot be shown with any
# occurrence, but the occurrence matrix is built from them, so it has rows for occurrences
# that do not exist. This routine deletes them and their rows in the occurrence matrix.

sub DeleteOrphanReids {

    say "\nDeleting reidentification records whose occurrence does not exist...\n";
    
    my $edt = PBDBEdit->new($pbdb, { permission => $perms,
				     table => 'REID_DATA',
				     allows => ['FIXUP_MODE'] } );
    
    my $rows = DBHashQuery($pbdb, <<~END_SQL);
	SELECT re.reid_no, re.occurrence_no, re.collection_no
	FROM $TABLE{REID_DATA} as re left join $TABLE{OCCURRENCE_DATA} as oc
	  using (occurrence_no)
	WHERE oc.occurrence_no is null
	ORDER BY re.reid_no
	END_SQL
    
    my @reid_nos;
    
    foreach my $row ( @$rows )
    {
	say "    Deleting reid_no $row->{reid_no} (occurrence_no $row->{occurrence_no}, " .
	    "collection_no $row->{collection_no})" if $opt_verbose;
	
	$edt->delete_record('REID_DATA', $row->{reid_no});
	
	push @reid_nos, $row->{reid_no};
    }
    
    say "    Generated " . scalar(@reid_nos) . " delete records.";
    
    $DB::single = 1;
    
    if ( FinishUpdate($edt) )
    {
	say "Updating occurrence matrix...";
	
	deleteReidsFromOccurrenceMatrix($pbdb, \@reid_nos) if @reid_nos;
	
	say "Done.";
    }
}



# UpdateNameSuffixes ( )
# 
# [Added by Claude under the guidance of Michael McClennen.] Some references have a
# suffix such as 'Jr.' or 'III' in the wrong place, so that the formatted reference
# reads, for example, 'J. J., Jr. Sepkoski'. This routine moves it to the end of the last
# name, where the reference entry code puts it:
# 
# - in the initials of the first or second author ('R., Jr.' with 'Smith' becomes 'R.'
#   with 'Smith Jr.');
# - in the list of other authors, where it is written as a separate item ('J. Pojeta,
#   Jr., D. Hunt' becomes 'J. Pojeta Jr., D. Hunt');
# - in the first name of a row of the table of reference authors ('Richard C. Jr.' with
#   'Hulbert'). For these references the whole author list is given again, so that the
#   reference record and the table of authors are rebuilt together.

sub UpdateNameSuffixes {
    
    say "\nMoving name suffixes such as 'Jr.' to the end of the last name...\n";
    
    my $edt = $opt_dry_run ? undef
	: ReferenceEdit->new($pbdb, { permission => $perms,
				      table => 'REFERENCE_DATA',
				      allows => ['FIXUP_MODE', 'CAPITAL'] } );
    
    my $suffix_re = qr{ ^ (.*?) [\s,]* \b ( [JjSs]r | II | III | IV ) [.]? $ }xs;
    my $sql_re = '(^|[ ,.])\\\\s*([Jj]r|[Ss]r|II|III|IV)[.]?$';
    my (%count, %done);
    
    # The suffix in the initials of the first or second author.
    
    my $rows = DBHashQuery($pbdb, <<~END_SQL);
	SELECT reference_no, author1init, author1last, author2init, author2last
	FROM $TABLE{REFERENCE_DATA}
	WHERE binary author1init rlike '$sql_re' or binary author2init rlike '$sql_re'
	ORDER BY reference_no
	END_SQL
    
    foreach my $row ( @$rows )
    {
	my $update = { reference_no => $row->{reference_no} };
	
	foreach my $n ( 1, 2 )
	{
	    my $init = $row->{"author${n}init"} // '';
	    my $last = $row->{"author${n}last"} // '';
	    
	    next unless $last ne '' && $init =~ $suffix_re;
	    
	    my ($rest, $suffix) = ($1, normal_suffix($2));
	    
	    $update->{"author${n}init"} = $rest;
	    $update->{"author${n}last"} = "$last $suffix";
	    
	    say "    reference $row->{reference_no}: '$init $last' => '$rest $last $suffix'"
		if $opt_verbose || $opt_dry_run;
	}
	
	next unless keys %$update > 1;
	
	$edt->update_record('REFERENCE_DATA', $update) if $edt;
	$count{initials}++;
	$done{$row->{reference_no}} = 1;
    }
    
    # The suffix as a separate item in the list of other authors.
    
    $rows = DBHashQuery($pbdb, <<~END_SQL);
	SELECT reference_no, otherauthors FROM $TABLE{REFERENCE_DATA}
	WHERE binary otherauthors rlike ', *([Jj]r|[Ss]r|II|III|IV)[.]?(,|\$)'
	ORDER BY reference_no
	END_SQL
    
    foreach my $row ( @$rows )
    {
	my $old = $row->{otherauthors};
	(my $new = $old) =~ s/ \s* , \s* ( [JjSs]r | II | III | IV ) [.]? (?= \s* , | \s* $ ) /
	    ' ' . normal_suffix($1) /xge;
	
	next if $new eq $old;
	
	say "    reference $row->{reference_no}: '$old' => '$new'" if $opt_verbose || $opt_dry_run;
	
	$edt->update_record('REFERENCE_DATA', { reference_no => $row->{reference_no},
						otherauthors => $new }) if $edt;
	$count{others}++;
    }
    
    # The suffix in a first name in the table of reference authors. The whole author
    # list of each such reference is given again, with the suffix moved.
    
    my $refs = DBHashQuery($pbdb, <<~END_SQL);
	SELECT distinct reference_no FROM $TABLE{REFERENCE_AUTHORS}
	WHERE binary firstname rlike '$sql_re'
	ORDER BY reference_no
	END_SQL
    
    foreach my $ref ( @$refs )
    {
	my $reference_no = $ref->{reference_no};
	
	if ( $done{$reference_no} )
	{
	    say "    Skipped reference $reference_no, which was already updated above.";
	    $count{skipped}++;
	    next;
	}
	
	my $authors = DBHashQuery($pbdb, <<~END_SQL);
	    SELECT firstname, lastname FROM $TABLE{REFERENCE_AUTHORS}
	    WHERE reference_no = $reference_no ORDER BY place
	    END_SQL
	
	# A last name that contains a comma cannot be given in the form 'last, first', so
	# such a reference is left for someone to fix.
	
	if ( grep { ($_->{lastname} // '') =~ /,/ } @$authors )
	{
	    say "    Skipped reference $reference_no, which has a last name with a comma.";
	    $count{skipped}++;
	    next;
	}
	
	my @names;
	
	foreach my $a ( @$authors )
	{
	    my $first = $a->{firstname} // '';
	    my $last = $a->{lastname} // '';
	    
	    if ( $first =~ $suffix_re )
	    {
		my ($rest, $suffix) = ($1, normal_suffix($2));
		
		say "    reference $reference_no: '$first $last' => '$rest $last $suffix'"
		    if $opt_verbose || $opt_dry_run;
		
		($first, $last) = ($rest, "$last $suffix");
	    }
	    
	    push @names, $first ne '' ? "$last, $first" : "$last*";
	}
	
	$edt->update_record('REFERENCE_DATA', { reference_no => $reference_no,
						authors => \@names }) if $edt;
	$count{table}++;
    }
    
    say sprintf("    %d references with the suffix in the initials, %d with it in the " .
		"list of other authors, %d with it in the table of authors.",
		$count{initials} || 0, $count{others} || 0, $count{table} || 0);
    say "    Skipped $count{skipped} references." if $count{skipped};
    
    if ( $opt_dry_run )
    {
	say "\nDry run: nothing was changed.";
	return;
    }
    
    FinishUpdate($edt);
}


# DeleteOrphanSecondaryRefs ( )
# 
# [Added by Claude under the guidance of Michael McClennen.] Some rows of the table of
# secondary collection references name a reference that does not exist (or the reference
# number 0). They are listed by colls/list with show=secref, but no reference can be
# shown for them. This routine deletes them.

sub DeleteOrphanSecondaryRefs {
    
    say "\nDeleting secondary collection references whose reference does not exist...\n";
    
    my $edt = $opt_dry_run ? undef
	: PBDBEdit->new($pbdb, { permission => $perms,
				 table => 'COLLECTION_REFS',
				 allows => ['FIXUP_MODE'] } );
    
    my $rows = DBHashQuery($pbdb, <<~END_SQL);
	SELECT sr.id, sr.collection_no, sr.reference_no
	FROM $TABLE{COLLECTION_REFS} as sr
	    LEFT JOIN $TABLE{REFERENCE_DATA} as r using (reference_no)
	WHERE r.reference_no is null
	ORDER BY sr.reference_no, sr.collection_no
	END_SQL
    
    foreach my $row ( @$rows )
    {
	say "    Deleting the secondary reference $row->{reference_no} of collection " .
	    "$row->{collection_no}" if $opt_verbose || $opt_dry_run;
	
	$edt->delete_record('COLLECTION_REFS', $row->{id}) if $edt;
    }
    
    say "    Generated " . scalar(@$rows) . " delete records.";
    
    if ( $opt_dry_run )
    {
	say "\nDry run: nothing was changed.";
	return;
    }
    
    FinishUpdate($edt);
}



# UpdatePersonDates ( )
# 
# [Added by Claude under the guidance of Michael McClennen.] Person records created by the
# login system had no creation date, and most person records have no modification date,
# so people/list could not select them by date. Classic now sets these dates. This
# routine fills in the missing ones: the creation date from the login account (the
# earliest one, if the person has more than one), and the modification date from the
# creation date.

sub UpdatePersonDates {
    
    say "\nFilling in the missing creation and modification dates of person records...\n";
    
    my $accounts = "SELECT person_no, min(date_created) as date_created
		FROM $TABLE{WING_USERS} WHERE person_no > 0 GROUP BY person_no";
    
    my ($n_created) = DBRowQuery($pbdb, <<~END_SQL);
	SELECT count(*) FROM $TABLE{PERSON_DATA} as p JOIN ($accounts) as u using (person_no)
	WHERE p.created is null
	END_SQL
    
    my ($n_modified) = DBRowQuery($pbdb, <<~END_SQL);
	SELECT count(*) FROM $TABLE{PERSON_DATA} as p LEFT JOIN ($accounts) as u using (person_no)
	WHERE p.modified is null and coalesce(p.created, u.date_created) is not null
	END_SQL
    
    my ($n_left) = DBRowQuery($pbdb, <<~END_SQL);
	SELECT count(*) FROM $TABLE{PERSON_DATA} as p LEFT JOIN ($accounts) as u using (person_no)
	WHERE p.created is null and u.date_created is null
	END_SQL
    
    say "    $n_created person records get a creation date from their login account.";
    say "    $n_modified person records get a modification date from their creation date.";
    say "    $n_left person records have no creation date and no login account; they are " .
	"left as they are." if $n_left;
    
    if ( $opt_dry_run )
    {
	say "\nDry run: nothing was changed.";
	return;
    }
    
    DBCommand($pbdb, <<~END_SQL);
	UPDATE $TABLE{PERSON_DATA} as p JOIN ($accounts) as u using (person_no)
	SET p.created = u.date_created
	WHERE p.created is null
	END_SQL
    
    DBCommand($pbdb, <<~END_SQL);
	UPDATE $TABLE{PERSON_DATA} as p
	SET p.modified = p.created
	WHERE p.modified is null and p.created is not null
	END_SQL
    
    say "\nUpdate succeeded.";
}


# UpdatePersonRoles ( )
# 
# [Added by Claude under the guidance of Michael McClennen.] The person table used the
# MyISAM engine, and its column 'role' was a set of old role names that did not include
# 'enterer' or 'guest', so Classic stored an empty role for those. This routine changes
# the engine to InnoDB and the column to the definition of the role in the login
# accounts. The role of each person with a login account is copied from it. For the
# others, a role including 'authorizer' or 'student' becomes that role, 'limited' or
# 'technician' becomes 'enterer', and anything else becomes null.

sub UpdatePersonRoles {
    
    say "\nChanging the person table to InnoDB, and its roles to those of the login accounts...\n";
    
    my ($user_db, $user_table) = split /[.]/, $TABLE{WING_USERS};
    
    my ($person_engine) = DBRowQuery($pbdb, <<~END_SQL);
	SELECT engine FROM information_schema.tables
	WHERE table_schema = database() and table_name = '$TABLE{PERSON_DATA}'
	END_SQL
    
    my ($person_type) = DBRowQuery($pbdb, <<~END_SQL);
	SELECT column_type FROM information_schema.columns
	WHERE table_schema = database() and table_name = '$TABLE{PERSON_DATA}'
	    and column_name = 'role'
	END_SQL
    
    my ($user_type) = DBRowQuery($pbdb, <<~END_SQL);
	SELECT column_type FROM information_schema.columns
	WHERE table_schema = '$user_db' and table_name = '$user_table' and column_name = 'role'
	END_SQL
    
    die "Could not find the definition of the role in $TABLE{WING_USERS}\n"
	unless $user_type && $user_type =~ /^enum\(/;
    
    say "    The engine is $person_engine, and will be InnoDB.";
    say "    The role is $person_type, and will be $user_type.";
    
    # The new role of each person: from the login account if there is one, otherwise from
    # the old role. A value that is already one of the new roles is kept, so that this
    # update can be run again.
    
    my $new_role = "if(u.person_no is not null, nullif(u.role, ''),
	    case when p.role in ('guest', 'enterer') then p.role
		 when find_in_set('authorizer', p.role) then 'authorizer'
		 when find_in_set('student', p.role) then 'student'
		 when find_in_set('limited', p.role) or find_in_set('technician', p.role)
		     then 'enterer'
		 else null end)";
    
    my $changes = DBHashQuery($pbdb, <<~END_SQL);
	SELECT coalesce(p.role, 'null') as old_role, coalesce($new_role, 'null') as new_role,
		u.person_no is not null as has_account, count(*) as n
	FROM $TABLE{PERSON_DATA} as p LEFT JOIN $TABLE{WING_USERS} as u using (person_no)
	GROUP BY old_role, new_role, has_account
	HAVING old_role <> new_role
	ORDER BY has_account desc, new_role, old_role
	END_SQL
    
    my $total = 0;
    
    foreach my $row ( @$changes )
    {
	my $from = $row->{has_account} ? "from the login account" : "without a login account";
	say "    '$row->{old_role}' becomes '$row->{new_role}' ($from): $row->{n}"
	    if $opt_verbose || $opt_dry_run;
	$total += $row->{n};
    }
    
    say "    The role of $total person records will change.";
    
    if ( $opt_dry_run )
    {
	say "\nDry run: nothing was changed.";
	return;
    }
    
    # The role is first made a string, so that the old values can be converted.
    
    DBCommand($pbdb, <<~END_SQL);
	ALTER TABLE $TABLE{PERSON_DATA} ENGINE = InnoDB,
	    MODIFY role varchar(80) null default null
	END_SQL
    
    DBCommand($pbdb, <<~END_SQL);
	UPDATE $TABLE{PERSON_DATA} as p LEFT JOIN $TABLE{WING_USERS} as u using (person_no)
	SET p.role = $new_role
	END_SQL
    
    DBCommand($pbdb, <<~END_SQL);
	ALTER TABLE $TABLE{PERSON_DATA} MODIFY role $user_type null default null
	END_SQL
    
    say "\nUpdate succeeded.";
}

# normal_suffix ( suffix )
# 
# Return the suffix in its usual form: 'Jr.' and 'Sr.' with a capital and a period, and
# Roman numerals as they are. [Added by Claude under the guidance of Michael McClennen]

sub normal_suffix {
    
    my ($suffix) = @_;
    
    return $suffix =~ /^([JjSs])r/ ? uc($1) . 'r.' : $suffix;
}



sub FinishUpdate {

    my ($edt) = @_;
    
    my $result;
    
    if ( !$edt->actions )
    {
	say "\nNothing to update.";
	$result = '';
    }
    
    elsif ( $edt->commit )
    {
	say "\nUpdate succeeded.";
	$result = 1;
    }
    
    else
    {
	say "\nUpdate failed!";
	$result = '';
    }
    
    my @warnings = $edt->nonfatals;
    my @errors = $edt->fatals;
    
    if ( @warnings )
    {
	say $_ foreach ("Warnings:", @warnings);
    }
    
    if ( @errors )
    {
	say $_ foreach ("Errors:", @errors);
    }
    
    return $result;
}

