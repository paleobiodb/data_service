#
# IntervalQuery
# 
# A class that returns information from the PaleoDB database about time intervals.
# 
# [Changed by Claude under the guidance of Michael McClennen: data1.1 rework. The
# operations run the data1.2 code, so the old query code and the commented-out code
# were removed.]
# 
# Author: Michael McClennen

use strict;

package PB1::IntervalData;

use HTTP::Validate qw(:validators);
use Carp qw(carp croak);
use PB1::Translate;		# [Added by Claude under the guidance of Michael McClennen]

our (@REQUIRES_ROLE) = qw(PB1::CommonData);

use Moo::Role;

no warnings 'numeric';


# initialize ( )
# 
# This routine is called automatically by the data service to initialize this
# class.

sub initialize {

    my ($class, $ds) = @_;
    
    # Define output blocks for displaying time interval information
    
    $ds->define_block('1.1:intervals:basic' =>
	{ select => [ qw(i.interval_no i.interval_name i.abbrev sm.scale_no sm.scale_level
			 sm.parent_no sm.color i.early_age i.late_age i.reference_no) ] },
	{ output => 'interval_no', com_name => 'oid' },
	    "A positive integer that uniquely identifies this interval",
	{ output => 'record_type', com_name => 'typ', com_value => 'int', value => 'interval' },
	    "The type of this object: 'int' for an interval",
	{ output => 'scale_no', com_name => 'sca' },
	    "The time scale in which this interval lies.  An interval may be reported more than",
	    "once, as a member of different time scales",
	# [Changed by Claude under the guidance of Michael McClennen: data1.1 rework. The
	# level now comes from the interval's type, for timescale 1 only.]
	{ output => 'scale_level', com_name => 'lvl', pbdb_name => 'level' },
	    "The level within the time scale to which this interval belongs: for time scale 1,",
	    "1 for an eon, 2 for an era, 3 for a period, 4 for an epoch, and 5 for an age.",
	    "For the other time scales, the level is 0.",
	{ output => 'interval_name', com_name => 'nam' },
	    "The name of this interval",
	{ output => 'abbrev', com_name => 'abr' },
	    "The standard abbreviation for the interval name, if any",
	{ output => 'parent_no', com_name => 'pid' },
	    "The identifier of the parent interval",
	{ output => 'color', com_name => 'col' },
	    "The standard color for displaying this interval",
	{ output => 'late_age', com_name => 'lag' },
	    "The late age boundary of this interval (in Ma)",
	{ output => 'early_age', com_name => 'eag' },
	    "The early age boundary of this interval (in Ma)",
	{ output => 'reference_no', com_name => 'rid', text_join => ', ', show_as_list => 1 },
	    "The identifier(s) of the references from which this data was entered");
    
    $ds->define_block('1.1:scales:basic' =>
	{ select => [ 'sc.scale_no', 'sc.scale_name', 'sc.levels as num_levels',
		      'sc.early_age', 'sc.late_age', 'sc.reference_no',
		      'sl.scale_level', 'sl.level_name' ] },
	{ output => 'scale_no', com_name => 'oid' },
	    "A positive integer that uniquely identifies this time scale",
	{ output => 'record_type', com_name => 'typ', com_value => 'scl', value => 'timescale' },
	    "The type of this object: 'scl' for a time scale",
	{ output => 'scale_name', com_name => 'nam' },
	    "The name of this time scale",
	{ output => 'num_levels', com_name => 'nlv' },
	    "The number of levels into which this time scale is organized",
	{ output => 'level_list', com_name => 'lvs', sub_record => '1.1:scales:level',
	  if_format => 'json' },
	    "A list of levels associated with this time scale, if more than one.",
	    "This field will only be present in C<json> responses.",
	{ output => 'scale_level', com_name => 'lvl', not_format => 'json' },
	    "Level number.",
	{ output => 'level_name', com_name => 'nam', pbdb_name => 'level', not_format => 'json' },
	    "Level name",
	{ output => 'early_age', com_name => 'eag' },
	    "The early bound of this time scale, in Ma",
	{ output => 'late_age', com_name => 'lag' },
	    "The late bound of this time scale, in Ma",
	{ output => 'reference_no', com_name => 'rid', show_as_list => 1 },
	    "The identifier(s) of the references from which this data was entered");
    
    $ds->define_block('1.1:scales:level' =>
	{ output => 'scale_level', com_name => 'lvl', pbdb_name => 'level' },
	    "Level number",
	{ output => 'level_name', com_name => 'nam' },
	    "Level name");
    
    # Then define some rulesets to describe the parameters accepted by the
    # operations defined here.
    
    $ds->define_ruleset('1.1:intervals:specifier' =>
	{ param => 'id', valid => POS_VALUE },
	    "Return the interval corresponding to the specified identifier. (REQUIRED)");
    
    $ds->define_ruleset('1.1:intervals:selector' => 
	{ param => 'scale_id', valid => [POS_VALUE, ENUM_VALUE('all')], 
	  list => ',', alias => 'scale',
	  error => "the value of {param} should be a list of positive integers or 'all'" },
	    "Return intervals from the specified time scale(s).",
	    "The value of this parameter should be a list of positive integers or 'all'",
	{ param => 'id', valid => POS_VALUE, list => ',' },
	    "Return intervals that have the specified identifiers",
	{ param => 'min_ma', valid => DECI_VALUE(0) },
	    "Return only intervals that are at least this old",
	{ param => 'max_ma', valid => DECI_VALUE(0) },
	    "Return only intervals that are at most this old",
	{ optional => 'order', valid => ENUM_VALUE('older', 'younger'), default => 'younger' },
	    "Return the intervals in order starting as specified.  Possible values include ",
	    "C<older>, C<younger>.  Defaults to C<younger>.");
    
    $ds->define_ruleset('1.1:intervals:list' => 
	{ allow => '1.1:intervals:selector' },
	{ allow => '1.1:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request");

    $ds->define_ruleset('1.1:intervals:single' => 
	{ allow => '1.1:intervals:specifier' },
	{ allow => '1.1:special_params' },
	"^You can also use any of the L<special parameters|node:special>  with this request");
    
    $ds->define_ruleset('1.1:scales:specifier' =>
	{ param => 'id', valid => POS_VALUE },
	    "Return the time scale corresponding to the specified identifier. (REQUIRED)");
    
    $ds->define_ruleset('1.1:scales:selector' =>
	"To return all time scales, use this URL path with no parameters.",
	{ param => 'id', valid => POS_VALUE, list => ',' },
	    "Return intervals that have the specified identifier(s).",
	    "You may specify more than one, as a comma-separated list.");
    
    $ds->define_ruleset('1.1:scales:single' =>
	{ require => '1.1:scales:specifier' },
	{ allow => '1.1:special_params' },
	"^You can also use any of the L<special parameters|node:special>  with this request");
    
    $ds->define_ruleset('1.1:scales:list' =>
	{ allow => '1.1:scales:selector' },
	{ allow => '1.1:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request");
    
}


# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] The levels
# of timescale 1, by interval type, as in the scale level table. The other timescales
# have no levels.

our (%SCALE_1_LEVEL) = ( eon => 1, era => 2, period => 3, epoch => 4, age => 5 );


# list_intervals_v12 ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Answer
# intervals/list by running the data1.2 operation intervals/list. Data1.1 selected
# intervals by containment within 'min_ma' and 'max_ma', and sorted them from youngest
# to oldest unless 'order=older' was given. The value 'all' of 'scale_id' selects the
# intervals of all timescales.

sub list_intervals_v12 {
    
    my ($request) = @_;
    
    my %params = ( extids => 'no', timerule => 'contain' );
    
    my @scale_ids = $request->clean_param_list('scale_id');
    my @ids = $request->clean_param_list('id');
    
    if ( grep { $_ eq 'all' } @scale_ids )
    {
	$params{all_records} = 1;
    }
    
    elsif ( @scale_ids )
    {
	$params{scale_id} = join(',', @scale_ids);
    }
    
    $params{id} = join(',', @ids) if @ids;
    
    foreach my $p ( qw(min_ma max_ma) )
    {
	my $v = $request->clean_param($p);
	$params{$p} = $v if defined $v && $v ne '';
    }
    
    $params{all_records} = 1 unless $params{scale_id} || $params{id};
    
    my $order = $request->clean_param('order') || 'younger';
    $params{order} = $order eq 'older' ? 'age.desc' : 'age.asc';
    
    PB1::Translate::v12_special_params($request, \%params);
    
    my $r2 = PB1::Translate::v12_list_execute($request, 'intervals/list.json', \%params) or return;
    
    PB1::Translate::v12_take_result($request, $r2, sub { });
    
    $request->{main_result} = [ map { v12_interval_record($_) } @{$request->{main_result}} ]
	if ref $request->{main_result} eq 'ARRAY';
    
    return 1;
}


# get_interval_v12 ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Answer
# intervals/single by running the data1.2 operation intervals/single. An identifier
# that is not found gives an empty result, as in data1.1.

sub get_interval_v12 {
    
    my ($request) = @_;
    
    my %params = ( extids => 'no', id => $request->clean_param('id') );
    
    my $r2 = PB1::Translate::v12_list_execute($request, 'intervals/single.json', \%params)
	or return;
    
    $request->{main_record} = v12_interval_record($r2->{main_record}) if $r2->{main_record};
    
    return 1;
}


# list_scales_v12 ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Answer
# scales/list and scales/single by running the data1.2 operation timescales/list. Data1.1
# also gave the levels of each timescale: in JSON as a list in each record, and in the
# other formats as one record per level. Only timescale 1 has levels (see
# %SCALE_1_LEVEL); the others have one empty level, as in data1.1.

sub list_scales_v12 {
    
    my ($request) = @_;
    
    my %params = ( extids => 'no' );
    
    if ( my @ids = $request->clean_param_list('id') )
    {
	$params{id} = join(',', @ids);
    }
    
    else
    {
	$params{all_records} = 1;
    }
    
    my $r2 = PB1::Translate::v12_list_execute($request, 'timescales/list.json', \%params)
	or return;
    
    my @levels = sort { $a->[0] <=> $b->[0] } map { [ $SCALE_1_LEVEL{$_}, ucfirst $_ ] }
	keys %SCALE_1_LEVEL;
    
    my $json = $request->output_format eq 'json';
    my @result;
    
    foreach my $t ( @{$r2->{main_result} || []} )
    {
	my $r = { scale_no => $t->{scale_no}, scale_name => $t->{scale_name},
		  reference_no => $t->{reference_no},
		  early_age => defined $t->{b_age} ? sprintf("%.5f", $t->{b_age}) : undef,
		  late_age => defined $t->{t_age} ? sprintf("%.5f", $t->{t_age}) : undef };
	
	my @list = $t->{scale_no} eq '1' ?
	    map { { scale_level => $_->[0], level_name => $_->[1] } } @levels : ( { } );
	
	$r->{num_levels} = $t->{scale_no} eq '1' ? scalar(@levels) : 0;
	
	if ( $json )
	{
	    $r->{level_list} = \@list;
	    push @result, $r;
	}
	
	else
	{
	    push @result, map { { %$r, %$_ } } @list;
	}
    }
    
    $request->{main_result} = \@result;
    
    return 1;
}


# v12_interval_record ( record )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Return a
# copy of a data1.2 interval record, converted into the one the data1.1 output block
# expects. The record is copied because data1.2 keeps its interval records in memory
# for later requests. Data1.1 gave the ages with five decimals, as they are stored.
# 
# Data1.2 does not load the level, and the scale map now gives 0 for every interval. For
# timescale 1, the level is the one that the interval's type has in that timescale (see
# %SCALE_1_LEVEL); it has no meaning for the others, so it stays 0.

sub v12_interval_record {
    
    my ($i) = @_;
    
    my $r = { %$i };
    
    $r->{early_age} = sprintf("%.5f", $r->{b_age}) if defined $r->{b_age};
    $r->{late_age} = sprintf("%.5f", $r->{t_age}) if defined $r->{t_age};
    $r->{scale_level} = ($r->{scale_no} // '') eq '1' && $r->{type} ? $SCALE_1_LEVEL{$r->{type}} // 0
	: 0;
    
    return $r;
}


1;
