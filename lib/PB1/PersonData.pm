#
# PersonData
# 
# A class that returns information from the PaleoDB database about a single
# registered database user or a category of users.
# 
# [Changed by Claude under the guidance of Michael McClennen: data1.1 rework. The
# operations run the data1.2 code, so the old query code and the commented-out code
# were removed.]
# 
# Author: Michael McClennen

use strict;

package PB1::PersonData;

use HTTP::Validate qw(:validators);

use Carp qw(carp croak);
use PB1::Translate;		# [Added by Claude under the guidance of Michael McClennen]

our (@REQUIRES_ROLE) = qw(PB1::CommonData);

use Moo::Role;

# initialize ( )
# 
# This routine is called by the data service to initialize this class.

sub initialize {

    my ($class, $ds) = @_;
    
   # Define the basic output block for person data.
    
    $ds->define_block('1.1:people:basic' =>
	{ select => [ qw(p.person_no p.name p.country p.institution
			 p.email p.is_authorizer) ] },
	{ output => 'person_no', com_name => 'oid' },
	    "A positive integer that uniquely identifies this database contributor",
	{ output => 'record_type', com_name => 'typ', com_value => 'prs', value => 'person' },
	    "The type of this object: {value} for a database contributor",
	{ output => 'name', com_name => 'nam' },
	    "The person's name",
	{ output => 'institution', com_name => 'ist' },
	    "The person's institution",
	{ output => 'country', com_name => 'ctr' },
	    "The database contributor's country");
    
    # Then some rulesets.
    
    $ds->define_ruleset('1.1:people:specifier' => 
	{ param => 'id', valid => POS_VALUE, alias => 'person_id' },
	    "The numeric identifier of the person to select");

    $ds->define_ruleset('1.1:people:selector' => 
	{ param => 'name', valid => ANY_VALUE },
	    "A name, in either order: 'J. Smith' or 'Smith, J.' with C<%> as a wildcard");

    $ds->define_ruleset('1.1:people:single' => 
	{ allow => '1.1:people:specifier' },
	{ allow => '1.1:special_params' });
    
    $ds->define_ruleset('1.1:people:list' => 
	{ require => '1.1:people:selector' },
	{ allow => '1.1:special_params' });
}
    

# get_person_v12 ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Answer
# people/single by running the data1.2 operation people/single. An identifier that is
# not found gives an empty result.

sub get_person_v12 {
    
    my ($request) = @_;
    
    my %params = ( extids => 'no', id => $request->clean_param('id') );
    
    my $r2 = PB1::Translate::v12_list_execute($request, 'people/single.json', \%params)
	or return;
    
    $request->{main_record} = v12_person_record($r2->{main_record}) if $r2->{main_record};
    
    return 1;
}


# list_people_v12 ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Answer
# people/list by running the data1.2 operation people/list.

sub list_people_v12 {
    
    my ($request) = @_;
    
    my %params = ( extids => 'no' );
    
    my $name = $request->clean_param('name');
    
    if ( defined $name && $name ne '' )
    {
	$params{name} = $name;
    }
    
    else
    {
	$params{all_records} = 1;
    }
    
    PB1::Translate::v12_special_params($request, \%params);
    
    my $r2 = PB1::Translate::v12_list_execute($request, 'people/list.json', \%params) or return;
    
    PB1::Translate::v12_take_result($request, $r2, sub {
	my ($request, $record) = @_;
	v12_person_record($record);
    });
    
    return 1;
}


# v12_person_record ( record )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Convert a
# data1.2 person record into the one the data1.1 output block expects.

sub v12_person_record {
    
    my ($r) = @_;
    
    $r->{name} //= $r->{real_name};
    
    return $r;
}


1;
