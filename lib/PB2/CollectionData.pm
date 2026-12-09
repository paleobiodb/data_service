# 
# CollectionData
# 
# A class that returns information from the PaleoDB database about a single
# collection or a category of collections.  This is a subclass of PBDataQuery.
# 
# Author: Michael McClennen

use strict;

use lib '..';

use feature 'unicode_strings';
use POSIX ();

package PB2::CollectionData;

use HTTP::Validate qw(:validators);

# [Changed by Claude under the guidance of Michael McClennen: the queries in this module
# name every table through %TABLE. Some named them directly, or through constants such
# as $COLL_MATRIX, so that in test mode they read the real tables instead of the test
# tables. The constants are no longer imported.]

use TableDefs qw(%TABLE);
use CoreTableDefs;
use ExternalIdent qw(generate_identifier %IDP %IDRE VALID_IDENTIFIER);
use IntervalBase qw(ts_defined ts_record ts_boundary_list ts_boundary_name);
use OccurrenceBase qw(parseIdentifiedName);
use Taxonomy;
use IntervalBase qw(ts_boundary_list ts_boundary_name);

use List::Util qw(any);
use Carp qw(carp croak);

use Moo::Role;

no warnings 'numeric';


our (@REQUIRES_ROLE) = qw(PB2::CommonData PB2::ConfigData PB2::ReferenceData PB2::IntervalData 
			  PB2::TaxonData);

our ($MAX_BIN_LEVEL) = 0;
our (%COUNTRY_NAME, %CONTINENT_NAME);
our (%ETVALUE, %EZVALUE);
our (%LITH_VALUE, %LITH_QUOTED, %LITHTYPE_VALUE);

our (%PCOORD_ALIAS, $PCOORD_DEFAULT);

our (@COLLECTION_METADATA, %IS_COLL_METADATA, %IS_METADATA_OP);

# initialize ( )
# 
# This routine is called once by Web::DataService in order to initialize this
# class.

sub initialize {
    
    my ($class, $ds) = @_;
    
    use utf8;
    
    my $dbh = $ds->get_connection;
    
    # First read the configuration information that describes how the
    # collections are organized into summary clusters (bins).
    
    my $bins = $ds->config_value('bins');
    
    if ( ref $bins eq 'ARRAY' )
    {
	my $bin_string = '';
	my $bin_level = 0;
	
	foreach (@$bins)
	{
	    $bin_level++;
	    $bin_string .= ", " if $bin_string;
	    $bin_string .= "bin_id_$bin_level";
	}
	
	$MAX_BIN_LEVEL = $bin_level;
    }
    
    # Then get a list of countries and continents.
    
    foreach my $r ( @$PB2::ConfigData::COUNTRIES )
    {
	$COUNTRY_NAME{$r->{cc2}} = $r->{country_name};
    }
    
    foreach my $r ( @$PB2::ConfigData::CONTINENTS )
    {
	$CONTINENT_NAME{$r->{cc3}} = $r->{continent_name};
    }

    # Define some value sets.
    
    @COLLECTION_METADATA = qw(collection_comments collection_dates collection_coverage
			      coll_meth collection_type collectors geogcomments
			      geology_comments taxonomy_comments preservation_comments
			      component_comments museum seq_strat assembl_comps pres_mode
			      taphonomy_comments local_section regional_section zone);
    
    %IS_COLL_METADATA = map { $_ => 1 } @COLLECTION_METADATA;

    %IS_METADATA_OP = ( ':' => 'like', '~' => 'rlike' );
    
    # Define an output map listing the blocks of information that can be
    # returned about collections.
    
    $ds->define_output_map('1.2:colls:basic_map' =>
	{ value => 'full', maps_to => '1.2:colls:full_info' },
	    "This is a shortcut for including all of the information that defines this record.",
	    "Currently, this includes the following blocks: C<B<loc>>, C<B<paleoloc>>,",
	    "C<B<prot>>, C<B<ages>>, C<B<stratext>>, C<B<lithext>>, C<B<geo>>, C<B<comps>>,",
	    "C<B<ctaph>>, C<B<methods>>, C<B<resgroup>>, C<B<refattr>>.",
	    "If we later add new data fields to the collection records, these will be included",
	    "by this block.  Therefore, if you are publishing a URL, it might be a good idea",
	    "to include B<C<show=full>>.",
        { value => 'loc', maps_to => '1.2:colls:loc' },
	    "Additional information about the geographic locality of the collection",
	{ value => 'locext', maps_to => '1.2:colls:locext' },
	    "Detailed information about the latitude and longitude of the collection, in",
	    "addition to all the fields from C<B<loc>>.",
	{ value => 'bin', maps_to => '1.2:colls:bin' },
	    "The list of geographic clusters to which the collection belongs.",
	{ value => 'mslink', maps_to => '1.2:colls:mslink' },
	    "The Macrostrat column and unit ids (if any) associated with the collection",
	{ value => 'paleoloc', maps_to => '1.2:colls:paleoloc' },
	    "Information about the paleogeographic locality of the collection,",
	    "evaluated according to the model(s) specified by the parameter C<pgm>.",
	{ value => 'prot', maps_to => '1.2:colls:prot' },
	    "Indicate whether the collection is on protected land",
        { value => 'time', maps_to => '1.2:colls:time' },
	    "This block is includes the field 'cx_int_no', which is needed by Navigator.",
	{ value => 'timebins', maps_to => '1.2:colls:timebins' },
	    "Shows a list of temporal bins into which each occurrence falls according",
	    "to the timerule selected for this request. You may select one using the",
	    "B<C<timerule>> parameter, or it will default to C<B<major>>.",
	{ value => 'timecompare', maps_to => '1.2:colls:timecompare' },
	    "Like B<C<timebins>>, but shows this information for all available",
	    "timerules.",
	{ value => 'ages', maps_to => '1.2:colls:ages' },
	    "If a precise age, or a maximum age, or a minimum age, has been determined",
	    "for this collection, this block provides that information.",
	{ value => 'strat', maps_to => '1.2:colls:strat' },
	    "Basic information about the stratigraphic context of the collection.",
	{ value => 'stratext', maps_to => '1.2:colls:stratext' },
	    "Detailed information about the stratigraphic context of collection,",
	    "in addition to all the fields from C<B<strat>>.",
	{ value => 'lith', maps_to => '1.2:colls:lith' },
	    "Basic information about the lithological context of the collection.",
	{ value => 'lithext', maps_to => '1.2:colls:lithext' },
	    "Detailed information about the lithological context of the collection,",
	    "In addition to all the fields from C<B<lith>>.",
	{ value => 'env', maps_to => '1.2:colls:env' },
	    "The paleoenvironment associated with this collection.",
	{ value => 'geo', maps_to => '1.2:colls:geo' },
	    "Information about the geological context of the collection (includes C<env>).",
	{ value => 'ctaph', maps_to =>'1.2:colls:taphonomy' },
	    "Information about the taphonomy of the collection and the mode of",
	    "preservation of the constituent fossils.",
	{ value => 'comps', maps_to => '1.2:colls:components' },
	    "Information about the various kinds of body parts and other things",
	    "found as part of this collection.",
	{ value => 'methods', maps_to => '1.2:colls:methods' },
	    "Information about the collection methods used",
        { value => 'rem', maps_to => '1.2:colls:rem', undocumented => 1 },
	    "Any additional remarks that were entered about the collection. This block is",
	    "deprecated, and the remarks fields are all reported under other output blocks.",
	{ value => 'resgroup', maps_to => '1.2:colls:resgroup' },
	    "The research group(s), if any, associated with this collection.",
        { value => 'ref', maps_to => '1.2:refs:primary' },
	    "The primary reference for the collection, as formatted text.",
        { value => 'refattr', maps_to => '1.2:refs:attr' },
	    "The author(s) and year of publication of the primary reference for the collection.",
	{ value => 'secref', maps_to => '1.2:colls:secref' },
	    "The identifiers of the primary and secondary references for the collection.",
	{ value => 'container', maps_to => '1.2:colls:container' },
	    "The name of the containing collection, if any.",
	{ value => 'ent', maps_to => '1.2:common:ent' },
	    "The identifiers of the people who authorized, entered and modified this record",
	{ value => 'entname', maps_to => '1.2:common:entname' },
	    "The names of the people who authorized, entered and modified this record",
        { value => 'crmod', maps_to => '1.2:common:crmod' },
	    "The C<created> and C<modified> timestamps from the collection record",
	{ value => 'edit', maps_to => '1.2:colls:edit_info' },
	    "All of the information necessary to edit a collection. This includes the blocks",
	    "C<B<locext>>, C<B<ages>>, C<B<stratext>>, C<B<lithext>>, C<B<geo>>, C<B<ctaph>>,",
	    "C<B<comps>>, C<B<methods>>, C<B<resgroup>>, C<B<entname>>, C<B<crmod>>",
	{ value => 'none' },
	    "Do not return any records. This can be used with data entry operations to",
	    "suppress the output.");
    
    # Then a map for the 'matchlocal' operation.
    
    $ds->define_output_map('1.2:colls:match_map' =>
        { value => 'loc', maps_to => '1.2:colls:loc' },
	    "Additional information about the geographic locality of the collection",
	{ value => 'locext', maps_to => '1.2:colls:locext' },
	    "Detailed information about the latitude and longitude of the collection, in",
	    "addition to all the fields from C<B<loc>>.",
	{ value => 'paleoloc', maps_to => '1.2:colls:paleoloc' },
	    "Information about the paleogeographic locality of the collection,",
	    "evaluated according to the model(s) specified by the parameter C<pgm>.",
	{ value => 'prot', maps_to => '1.2:colls:prot' },
	    "Indicate whether the collection is on protected land",
	{ value => 'timebins', maps_to => '1.2:colls:timebins' },
	    "Shows a list of temporal bins into which each collection falls according",
	    "to the timerule selected for this request. You may select one using the",
	    "B<C<timerule>> parameter, or it will default to C<B<major>>.",
	{ value => 'ages', maps_to => '1.2:colls:ages' },
	    "If a precise age, or a maximum age, or a minimum age, has been determined",
	    "for this collection, this block provides that information.",
	{ value => 'strat', maps_to => '1.2:colls:strat' },
	    "Basic information about the stratigraphic context of the collection.",
	{ value => 'stratext', maps_to => '1.2:colls:stratext' },
	    "Detailed information about the stratigraphic context of collection,",
	    "in addition to all the fields from C<B<strat>>.",
	{ value => 'lith', maps_to => '1.2:colls:lith' },
	    "Basic information about the lithological context of the collection.",
	{ value => 'lithext', maps_to => '1.2:colls:lithext' },
	    "Detailed information about the lithological context of the collection,",
	    "In addition to all the fields from C<B<lith>>.",
	{ value => 'env', maps_to => '1.2:colls:env' },
	    "The paleoenvironment associated with this collection.",
	{ value => 'geo', maps_to => '1.2:colls:geo' },
	    "Information about the geological context of the collection (includes C<env>).",
	{ value => 'ctaph', maps_to =>'1.2:colls:taphonomy' },
	    "Information about the taphonomy of the collection and the mode of",
	    "preservation of the constituent fossils.",
	{ value => 'comps', maps_to => '1.2:colls:components' },
	    "Information about the various kinds of body parts and other things",
	    "found as part of this collection.",
	{ value => 'methods', maps_to => '1.2:colls:methods' },
	    "Information about the collection methods used",
        { value => 'rem', maps_to => '1.2:colls:rem', undocumented => 1 },
	    "Any additional remarks that were entered about the collection. This block is",
	    "deprecated, and the remarks fields are all reported under other output blocks.",
	{ value => 'resgroup', maps_to => '1.2:colls:resgroup' },
	    "The research group(s), if any, associated with this collection.",
        { value => 'ref', maps_to => '1.2:refs:primary' },
	    "The primary reference for the collection, as formatted text.",
	{ value => 'secref', maps_to => '1.2:colls:secref' },
	    "Include the identifiers of the secondary references for the collection.",
	{ value => 'ent', maps_to => '1.2:common:ent' },
	    "The identifiers of the people who authorized, entered and modified this record",
	{ value => 'entname', maps_to => '1.2:common:entname' },
	    "The names of the people who authorized, entered and modified this record",
        { value => 'crmod', maps_to => '1.2:common:crmod' },
	    "The C<created> and C<modified> timestamps from the collection record");
    
    # Then a map for geographic summary clusters.
    
    $ds->define_output_map('1.2:colls:summary_map' =>
	{ value => 'bin' },
	    "The list of larger-scale clusters to which this cluster belongs.",
	{ value => 'paleoloc', maps_to => '1.2:summary:paleoloc' },
	    "The paleo-coordinates of each cluster",
        { value => 'ext', maps_to => '1.2:colls:ext' },
	    "Additional information about the geographic extent of each cluster.",
        { value => 'time', maps_to => '1.2:colls:time' },
	  # This block is defined in our parent class, CollectionData.pm
	    "Additional information about the temporal range of the",
	    "cluster.");
    
    # Then a map for geological strata.
    
    $ds->define_output_map('1.2:strata:basic_map' =>
	{ value => 'coords', maps_to => '1.2:strata:coords' },
	    "The geographic bounds (latitude and longitude) of the selected",
	    "occurrences in each stratum",
	# { value => 'gplates', maps_to => '1.2:strata:gplates' },
	{ value => 'gplates' },
	    "! This block is now obsolete",
	    # "The identifier(s) of the geological plate(s) on which the selected",
	    # "occurrences in each strataum are located, from the paleocoordinate",
	    # "model selected using the parameter C<pgm>.",
	# { value => 'splates', maps_to => '1.2:strata:splates' },
	{ value => 'splates' },
	    "! This block is now obsolete.");
    
    # Then define the output blocks which these mention.
    
    $ds->define_block('1.2:colls:basic' =>
	{ select => ['c.collection_no', 'cc.collection_name', 'cc.collection_subset as container_no', 
		     'cc.collection_aka', 'cc.formation', 'c.lat', 'c.lng', 'c.n_occs',
		     'c.early_age', 'c.late_age',
		     'ei.interval_name as early_interval', 'li.interval_name as late_interval',
		     'c.reference_no', 'c.access_level', 'cc.access_level as real_access',
		     'cc.release_date', 'now() as today'], 
	  tables => ['cc', 'ei', 'li', 'r'] },
	{ output => 'collection_no', dwc_name => 'collectionID', com_name => 'oid' },
	    "A unique identifier for the collection.  This will be a string if the result",
	    "format is JSON.  For backward compatibility, all identifiers in text format",
	    "results will continue to be integers.",
	{ output => 'record_type', com_name => 'typ', value => $IDP{COL} },
	    "The type of this object: C<$IDP{COL}> for a collection",
        { output => '_label', com_name => 'rlb', if_tag => 'entry' },
	    "For data entry operations, this field will report the record",
	    "label value, if any, that was submitted with each record.",
        { output => '_status', com_name => 'sta', if_tag => 'entry' },
	    "records that were deleted will have the value 'deleted' in this field.",
	{ output => 'permissions', com_name => 'prm' },
	    "The accessibility of this record.  If empty, then the record is",
	    "public.  Otherwise, the value of this record will be one",
	    "of the following:", "=over",
	    "=item members", "The record is accessible to database members only.",
	    "=item authorizer", "The record is accessible to its authorizer group,",
	    "and to any other authorizer groups given permission.",
	    "=item group(...)", "The record is accessible to",
	    "members of the specified research group(s) only.",
	    "=back",
	{ output => 'authorization', com_name => 'atz' },
	    "The value of this record will be 'owner' if the requesting user is the",
	    "authorizer or enterer of this collection, or 'admin' if the requesting",
	    "user has administrative permission over the collections table.",
	{ set => '*', code => \&process_permissions },
	{ output => 'real_access', com_name => 'accl', pbdb_name => 'access_level', if_block => 'edit' },
	    "The access level stored for this collection, regardless of whether",
	    "it is still restricted.",
	{ output => 'access_resgroup', com_name => 'accr', if_block => 'edit' },
	    "The research group that has access to this collection, if any.",
	{ output => 'release_on', com_name => 'rld' },
	    "If this record is not publicly accessible, this field contains the date",
	    "on which it will become so.",
	{ output => 'release_date', com_name => 'rlds', if_block => 'edit' },
	    "The release date stored for this collection, interpreted for editing",
	# [Changed by Claude under the guidance of Michael McClennen: 'not_block' names
	# the block, which is also set when another block includes it. With the key
	# 'strat', the field was output twice with 'show=full' or 'show=stratext'.]
	{ output => 'formation', com_name => 'sfm', not_block => '1.2:colls:strat' },
	    "The formation in which the collection was found",
	{ output => 'lng', dwc_name => 'decimalLongitude', com_name => 'lng', data_type => 'dec' },
	    "The longitude at which the collection is located (in degrees)",
	{ output => 'lat', dwc_name => 'decimalLatitude', com_name => 'lat', data_type => 'dec' },
	    "The latitude at which the collection is located (in degrees)",
	{ output => 'collection_name', dwc_name => 'collectionCode', com_name => 'nam' },
	    "The name which identifies the collection, not necessarily unique",
	{ output => 'container_no', com_name => 'ctno' },
	    "If the collection is a subset of another one, this field provides the identifier",
	    "of the containing collection.",
	{ output => 'collection_aka', com_name => 'aka' },
	    "An alternate name for the collection, or additional remarks about it.",
	{ output => 'n_occs', com_name => 'noc', data_type => 'pos' },
	    "The number of occurrences in the collection. If the search parameters specify a",
	    "specific taxon, this field will report the number of occurrences of that taxon",
	    "in each returned collection. Otherwise, it will report the total number of occurrences",
	    "in each returned collection.",
	{ output => 'early_interval', com_name => 'oei', pbdb_name => 'early_interval' },
	    "The specific geologic time range associated with the collection (not necessarily a",
	    "standard interval), or the interval that begins the range if C<late_interval> is also given",
	{ output => 'late_interval', com_name => 'oli', pbdb_name => 'late_interval', dedup => 'early_interval' },
	    "The interval that ends the specific geologic time range associated with the collection",
	{ output => 'early_age', com_name => 'eag', pbdb_name => 'max_ma', data_type => 'dec' },
	    "The early bound of the geologic time range associated with this collection (in Ma)",
	{ output => 'late_age', com_name => 'lag', pbdb_name => 'min_ma', data_type => 'dec' },
	    "The late bound of the geologic time range associated with this collection (in Ma)",
	{ output => 'ref_author', dwc_name => 'recordedBy', com_name => 'aut', 
	  if_block => '1.2:refs:attr' },
	    "The attribution (author and year) of the collection",
	{ output => 'ref_pubyr', com_name => 'pby', if_block => '1.2:refs:attr' },
	    "The year in which the collection was published",
	{ set => '*', code => \&fixTimeOutput },
	# { set => 'reference_no', from => '*', code => \&set_collection_refs, if_block => 'secref' },
	{ output => 'reference_no', com_name => 'rid' },
	    "The identifier of the primary reference from which this data was entered.",
	{ output => 'reference_nos', com_name => 'rfs', if_block => '1.2:colls:secref' },
	    "A list of identifiers of all of the references associated with this collection.",
	    "In general, these include the primary reference plus any other references from which",
	    "occurrences were entered.",
	{ set => '*', code => \&process_coll_ids });
    
    $ds->define_block('1.2:colls:match' =>
	{ select => ['c.collection_no', 'cc.collection_name', 'cc.collection_subset as container_no', 
		     'cc.collection_aka', 'cc.formation', 'c.n_occs',
		     'ei.interval_name as early_interval', 'li.interval_name as late_interval',
		     'cc.country', 'cc.state', 'c.reference_no',
		     'cc.access_level as real_access', 'cc.release_date', 'now() as today',
		     'r.author1init as r_ai1', 'r.author1last as r_al1', 'r.author2init as r_ai2', 
	  	     'r.author2last as r_al2', 'r.otherauthors as r_oa', 'r.pubyr as r_pubyr',
		     'cc.authorizer_no'], 
	  tables => ['cc', 'ei', 'li', 'r'] },
	{ output => 'collection_no', com_name => 'oid' },
	    "The unique identifier of the collection.  This will be a string if the result",
	    "format is JSON.  For backward compatibility, all identifiers in text format",
	    "results will continue to be integers.",
	{ output => 'record_type', com_name => 'typ', value => $IDP{COL} },
	    "The type of this object: C<$IDP{COL}> for a collection",
	{ output => 'real_access', pbdb_name => 'access_level', com_name => 'prm' },
	    "The accessibility of this record.  If empty, then the record is",
	    "public.  Otherwise, the value of this record will be one",
	    "of the following:", "=over",
	    "=item database members", "The record is accessible to database members only.",
	    "=item authorizer only", "The record is accessible to its authorizer group,",
	    "and to any other authorizer groups given permission.",
	    "=item group members", "The record is accessible to",
	    "members of its associated research group(s) only.",
	    "=back",
	{ output => 'release_date', com_name => 'rld' },
	    "If this record is not publicly accessible, this field contains the date",
	    "on which it will become so.",
	{ set => 'permissions', from => '*', code => \&process_permissions },
	{ output => 'collection_name', com_name => 'nam' },
	    "The name which identifies the collection, not necessarily unique",
	{ output => 'container_no', com_name => 'ctno' },
	    "If the collection is a subset of another one, this field provides the identifier",
	    "of the containing collection.",
	{ output => 'collection_aka', com_name => 'aka' },
	    "An alternate name for the collection, or additional remarks about it.",
	{ output => 'n_occs', com_name => 'noc', data_type => 'pos' },
	    "The number of occurrences in the collection. If the search parameters specify a",
	    "specific taxon, this field will report the number of occurrences of that taxon",
	    "in each returned collection. Otherwise, it will report the total number of occurrences",
	    "in each returned collection.",
	{ output => 'early_interval', com_name => 'oei', pbdb_name => 'early_interval' },
	    "The specific geologic time range associated with the collection (not necessarily a",
	    "standard interval), or the interval that begins the range if C<late_interval>",
	    "is also given",
	{ output => 'late_interval', com_name => 'oli', pbdb_name => 'late_interval', 
	  dedup => 'early_interval' },
	    "The interval that ends the specific geologic time range associated with the collection",
	{ set => '*', code => \&fixTimeOutput },
	{ output => 'country', com_name => 'cou' },
	    "The country in which the collection is located.",
	# [Changed by Claude under the guidance of Michael McClennen: 'state' and 'county'
	# are left out with the block 'loc', which outputs them too. They were output
	# twice.]
	{ output => 'state', com_name => 'stp', not_block => '1.2:colls:loc' },
	    "The state or province in which the collection is located, if specified.",
	{ output => 'county', com_name => 'cny', not_block => '1.2:colls:loc' },
	    "The county or region in which the collection is located, if specified.",
	{ set => 'distance', from => 'distance', code => \&process_distance },
	{ output => 'distance', com_name => 'dst' },
	    "The distance from this collection to the center of the search bounding box.",
	    "This field is only returned if the parameters C<B<latmin>>, C<B<latmax>>,",
	    "C<B<lngmin>>, and C<B<lngmax>> are all specified.",
	{ output => 'reference_no', com_name => 'rid' },
	    "The identifier of the primary reference from which this data was entered.",
        { set => 'ref_author', from => '*', code => \&PB2::ReferenceData::format_authors },
	{ output => 'ref_author', com_name => 'aut' },
	    "The author of the primary bibliographic reference for this collection",
	{ output => 'r_pubyr', com_name => 'pby' },
	    "The year in which the primary bibliographic reference for this collection",
	    "was published",
	{ set => '*', code => \&PB2::CommonData::process_entnames },
	# [Changed by Claude under the guidance of Michael McClennen: left out with the
	# block 'entname', which outputs it too. It was output twice.]
	{ output => 'authorizer', com_name => 'ath', not_block => '1.2:common:entname' },
	    "The name of the person who authorized the entry of this record",
	{ set => '*', code => \&process_coll_ids });
    
    my (@bin_levels, @bin_fields);
    
    foreach my $level ( reverse 1..$MAX_BIN_LEVEL )
    {
	push @bin_levels, { output => "bin_id_$level", com_name => "lv$level" };
	push @bin_levels, "The identifier of the level-$level cluster in which the collection or cluster is located";
	push @bin_fields, "c.bin_id_$level";
    }
    
    $ds->define_block('1.2:colls:bin' => 
	{ select =>  \@bin_fields, tables => [ 'c' ] },
	@bin_levels);
    
    $ds->define_block('1.2:colls:mslink' =>
	{ select => ['group_concat(distinct msu.col_id order by msu.col_id) as column_id',
		     'group_concat(distinct msu.unit_id order by msu.unit_id) as unit_id' ], 
	  tables => ['msu'] },
	{ output => 'column_id', com_name => 'msc' },
	    "The macrostrat column identifier(s), if any, associated with this collection.",
	{ output => 'unit_id', com_name => 'msu' },
	    "The macrostrat unit identifier(s), if any, associated with this collection.");
    
    $ds->define_block('1.2:colls:rem');	# this block is deprecated, but we don't want to return an error
                                        # if specified
    
    $ds->define_block('1.2:colls:name' =>
	{ select => ['cc.collection_name', 'cc.collection_subset as container_no', 'cc.collection_aka' ],
	  tables => ['cc'] },
	{ output => 'collection_name', dwc_name => 'collectionCode', com_name => 'cnm' },
	    "An arbitrary name which identifies the collection, not necessarily unique",
	{ output => 'container_no', com_name => 'ctno' },
	    "If the collection is a subset of another one, this field provides the identifier",
	    "of the containing collection.",
	{ output => 'collection_aka', com_name => 'aka' },
	    "An alternate name for the collection, or additional remarks about it.");
    
    $ds->define_block('1.2:colls:loc' =>
	{ select => ['c.cc', 'cc.state', 'cc.county', 'cc.geogscale', 'cc.geogcomments',
		     'cc.latlng_basis', 'cc.latlng_precision', 'cc.altitude_value', 'cc.altitude_unit'],
	  tables=> ['cc'] },
	{ output => 'cc', com_name => 'cc2' },
	    "The country in which the collection is located, encoded as",
	    "L<ISO-3166-1 alpha-2|https://en.wikipedia.org/wiki/ISO_3166-1_alpha-2>",
	{ output => 'state', com_name => 'stp' },
	    "The state or province in which the collection is located, if known",
	{ output => 'county', com_name => 'cny' },
	    "The county or municipal area in which the collection is located, if known",
	{ output => 'latlng_basis', if_vocab => 'pbdb' },
	    "The basis of the reported location of the collection.  Follow this link for a",
	    "L<list of basis and precision codes|node:general/basis_precision>.  This field and",
	    "the next are only included in responses using the pbdb vocabulary.",
	{ output =>'latlng_precision', if_vocab => 'pbdb' },
	    "The precision of the collection coordinates.  Follow the above",
	    "link for a list of the code values.",
	{ set => 'prc', from => '*', code => \&generateBasisCode, if_vocab => 'com' },
	{ output => 'prc', pbdb_name => '', com_name => 'prc', if_vocab => 'com' },
	    "A two-letter code indicating the basis and precision of the geographic",
	    "coordinates. This field is reported instead of C<latlng_basis> and",
	    "C<latlng_precision> in responses that use the compact vocabulary.",
	    "Follow the above link for a list of the code values.",
	{ output => 'altitude_value', com_name => 'altv' },
	    "The reported altitude of the collection.",
	{ output => 'altitude_unit', com_name => 'altu' },
	    "The unit in which the altitude is expressed, either 'meters' or 'feet'.",
	{ output => 'geogscale', com_name => 'gsc' },
	    "The geographic scale of the collection.",
	{ output => 'geogcomments', com_name => 'ggc' },
	    "Additional comments about the geographic location of the collection");
    
    $ds->define_block('1.2:colls:locext' =>
	{ include => '1.2:colls:loc' },
	{ select => ['cc.latdeg', 'cc.latmin', 'cc.latsec', 'cc.latdec', 'cc.latdir',
		     'cc.lngdeg', 'cc.lngmin', 'cc.lngsec', 'cc.lngdec', 'cc.lngdir',
		     'cc.gps_datum'] },
	{ output => 'latdeg', com_name => 'latd' },
	    "The degrees of latitude of the collection location",
	{ output => 'latmin', com_name => 'latm' },
	    "The minutes of latitude of the collection location",
	{ output => 'latsec', com_name => 'lats' },
	    "The seconds of latitude of the collection location",
	{ output => 'latdec', com_name => 'latf' },
	    "The fraction of a degree of latitude of the collection location. This will",
	    "be empty if either minutes or seconds of latitude are specified, and vice versa.",
	{ output => 'latdir', com_name => 'latn' },
	    "The latitude direction of the collection location, either 'North' or 'South'.",
	{ output => 'lngdeg', com_name => 'lngd' },
	    "The degrees of longitude of the collection location",
	{ output => 'lngmin', com_name => 'lngm' },
	    "The minutes of longitude of the collection location",
	{ output => 'lngsec', com_name => 'lngs' },
	    "The seconds of longitude of the collection location",
	{ output => 'lngdec', com_name => 'lngf' },
	    "The fraction of a degree of longitude of the collection location. This will",
	    "be empty if either minutes or seconds of longitude are specified, and vice versa.",
	{ output => 'lngdir', com_name => 'lnge' },
	    "The longitude direction of the collection location, either 'East' or 'West'.",
	{ output => 'gps_datum', com_name => 'gpsd' },
	    "The GPS datum used in computing the latitude and longitude.");
    
    $ds->define_block('1.2:colls:paleoloc' =>
	{ select => 'PALEOCOORDS' },
	{ set => '*', code => \&process_paleocoords },
	{ output => 'paleomodel', com_name => 'pm1' },
	    "The primary model specified by the parameter C<pgm>.  This",
	    "field will only be included if more than one model is indicated.",
	{ output => 'geoplate', com_name => 'gpl' },
	    "The identifier of the geological plate on which the collection lies,",
	    "evaluated according to the primary model indicated by the parameter C<pgm>.",
	    "This might be either a number or a string.",
	{ output => 'paleoage', com_name => 'ps1' },
	    "Indicates whether these paleocoordinates were computed at the",
	    "early, mid, or late end of the age range for each collection",
	{ output => 'paleolng', com_name => 'pln', data_type => 'dec' },
	    "The paleolongitude of the collection, evaluated according to the",
	    "primary model indicated by the parameter C<pgm>.",
	{ output => 'paleolat', com_name => 'pla', data_type => 'dec' },
	    "The paleolatitude of the collection, evaluated according to the",
	    "primary model indicated by the parameter C<pgm>.",
	{ output => 'paleoage_b', com_name => 'ps1_b' },
	    "Alternate age selector",
	{ output => 'paleolng_b', com_name => 'pln_b', data_type => 'dec' },
	    "Paleolongitude corresponding to the alternate age selector",
	{ output => 'paleolat_b', com_name => 'pla_b', data_type => 'dec' },
	    "Paleolatitude corresponding to the alternate age selector",
	{ output => 'paleoage_c', com_name => 'ps1_c' },
	    "Alternate age selector",
	{ output => 'paleolng_c', com_name => 'pln_c', data_type => 'dec' },
	    "Paleolongitude corresponding to the alternate age selector",
	{ output => 'paleolat_c', com_name => 'pla_c', data_type => 'dec' },
	    "Paleolatitude corresponding to the alternate age selector",
	{ output => 'paleomodel2', com_name => 'pm2', if_field => 'paleomodel2' },
	    "An alternate model specified by the parameter C<pgm>. This",
	    "field will only be included if more than one model is indicated.",
	    "There may also be C<paleomodel3>, etc.",
	{ output => 'geoplate2', com_name => 'gp2', if_field => 'paleomodel2' },
	    "An alternate geological plate identifier, if the C<pgm> parameter",
	    "indicates more than one model.  There may also be C<geoplate3>, etc.",
	{ output => 'paleoage2', com_name => 'ps2', if_field => 'paleomodel2' },
	    "Indicates whether the second paleocoordinates were computed at the",
	    "early, mid, or late end of the age range for each collection",
	{ output => 'paleolng2', com_name => 'pln2', data_type => 'dec', if_field => 'paleomodel2' },
	    "An alternate paleolongitude for the collection, if the C<pgm> parameter",
	    "indicates more than one model.  There may also be C<paleolng3>, etc.",
	{ output => 'paleolat2', com_name => 'pla2', data_type => 'dec', if_field => 'paleomodel2' },
	    "An alternate paleolatitude for the collection, if the C<pgm> parameter",
	    "indicates more than one model.  There may also be C<paleolat3>, etc.",
	{ output => 'paleoage2_b', com_name => 'ps2_b', if_field => 'paleomodel2' },
	    "Alternate age selector",
	{ output => 'paleolng2_b', com_name => 'pln2_b', data_type => 'dec', if_field => 'paleomodel2' },
	    "Paleolongitude corresponding to the alternate age selector",
	{ output => 'paleolat2_b', com_name => 'pla2_b', data_type => 'dec', if_field => 'paleomodel2' },
	    "Paleolatitude corresponding to the alternate age selector",
	{ output => 'paleoage2_c', com_name => 'ps2_c', if_field => 'paleomodel2' },
	    "Alternate age selector",
	{ output => 'paleolng2_c', com_name => 'pln2_c', data_type => 'dec', if_field => 'paleomodel2' },
	    "Paleolongitude corresponding to the alternate age selector",
	{ output => 'paleolat2_c', com_name => 'pla2_c', data_type => 'dec', if_field => 'paleomodel2' },
	    "Paleolatitude corresponding to the alternate age selector",
	{ output => 'paleomodel3', com_name => 'pm3', if_field => 'paleomodel3' }, 
	    "! these do not need to be documented separately...",
	{ output => 'geoplate3', com_name => 'gp3', if_field => 'paleomodel3' }, "!",
	{ output => 'paleoage3', com_name => 'ps3', if_field => 'paleomodel3' }, "!",
	{ output => 'paleolng3', com_name => 'pln3', data_type => 'dec', if_field => 'paleomodel3' }, "!",
	{ output => 'paleolat3', com_name => 'pla3', data_type => 'dec', if_field => 'paleomodel3' }, "!",
	{ output => 'paleoage3_b', com_name => 'ps3_b', if_field => 'paleomodel3' }, "!",
	{ output => 'paleolng3_b', com_name => 'pln3_b', data_type => 'dec', if_field => 'paleomodel3' }, "!",
	{ output => 'paleolat3_b', com_name => 'pla3_b', data_type => 'dec', if_field => 'paleomodel3' }, "!",
	{ output => 'paleoage3_c', com_name => 'ps3_c', if_field => 'paleomodel3' }, "!",
	{ output => 'paleolng3_c', com_name => 'pln3_c', data_type => 'dec', if_field => 'paleomodel3' }, "!",
	{ output => 'paleolat3_c', com_name => 'pla3_c', data_type => 'dec', if_field => 'paleomodel3' }, "!",
	{ output => 'paleomodel4', com_name => 'pm4', if_field => 'paleomodel4' }, "!",
	{ output => 'geoplate4', com_name => 'gp4', if_field => 'paleomodel4' }, "!",
	{ output => 'paleoage4', com_name => 'ps4', if_field => 'paleomodel4' }, "!",
	{ output => 'paleolng4', com_name => 'pln4', data_type => 'dec', if_field => 'paleomodel4' }, "!",
	{ output => 'paleolat4', com_name => 'pla4', data_type => 'dec', if_field => 'paleomodel4' }, "!",
	{ output => 'paleoage4_b', com_name => 'ps4_b', if_field => 'paleomodel4' }, "!",
	{ output => 'paleolng4_b', com_name => 'pln4_b', data_type => 'dec', if_field => 'paleomodel4' }, "!",
	{ output => 'paleolat4_b', com_name => 'pla4_b', data_type => 'dec', if_field => 'paleomodel4' }, "!",
	{ output => 'paleoage4_c', com_name => 'ps4_c', if_field => 'paleomodel4' }, "!",
	{ output => 'paleolng4_c', com_name => 'pln4_c', data_type => 'dec', if_field => 'paleomodel4' }, "!",
	{ output => 'paleolat4_c', com_name => 'pla4_c', data_type => 'dec', if_field => 'paleomodel4' }, "!");
    
    $ds->define_block('1.2:summary:paleoloc' =>
	{ select => ['sp.plate_no', 'sp.paleo_lat', 'sp.paleo_lng'] },
	{ output => 'plate_no', com_name => 'gpl' },
	    "The geologic plate on which this summary cluster is located",
	{ output => 'paleo_lng', com_name => 'pln' },
	    "The paleolongitude of this summary cluster, averaged over its collections",
	{ output => 'paleo_lat', com_name => 'pla' },
	    "The paleolatitude of this summary cluster, averaged over its collections");
    
#	    "L<list|ftp://ftp.earthbyte.org/earthbyte/GPlates/SampleData/FeatureCollections/Rotations/Global_EarthByte_PlateIDs_20071218.pdf>",
#	    "established by the L<Earthbyte Group|http://www.earthbyte.org/>.");
    
    $ds->define_block('1.2:colls:prot' =>
	{ select => ['c.cc', 'c.protected'] },
	# [Changed by Claude under the guidance of Michael McClennen: 'not_block' names
	# the block, as above. With the key 'loc', the field was output twice with
	# 'show=full'.]
	{ output => 'cc', com_name => 'cc2', not_block => '1.2:colls:loc' },
	    "The country in which the collection is located, encoded as",
	    "L<ISO-3166-1 alpha-2|https://en.wikipedia.org/wiki/ISO_3166-1_alpha-2>",
	{ output => 'protected', com_name => 'ptd' },
	    "The protected status of the land on which the collection is located, if known.");
    
    # [Changed by Claude under the guidance of Michael McClennen: 'early_int_no' and
    # 'late_int_no' are selected too, for the data1.1 block 'time'. They are not output.]
    
    $ds->define_block('1.2:colls:time' =>
	{ select => ['im.cx_int_no', 'im.early_int_no', 'im.late_int_no'], tables => 'im' },
	{ output => 'cx_int_no', com_name => 'cxi' },
    	    "The identifier of the most specific single interval from the selected timescale that",
    	    "covers the entire time range associated with the collection or cluster.");
    
    $ds->define_block('1.2:colls:timebins' =>
	{ set => '*', code => \&generate_timebins },
	{ output => 'time_bins', com_name => 'tbl' },
	    "A list of time intervals into which this occurrence or collection is placed",
	    "according to the timerule selected for this operation. You can see which",
	    "rule is selected by including the B<C<datainfo>> parameter. A value of",
	    "- means that the time range is too large to match any bin under",
	    "this timerule.");
    
    $ds->define_block('1.2:colls:timecompare' =>
	{ set => '*', code => \&generate_timecompare },
	{ output => 'time_contain', com_name => 'tbc' },
	    "List of time intervals into which this occurrence or collection would be placed",
	    "according to the C<B<contain>> timerule, or - if the range is too large.",
	{ output => 'time_major', com_name => 'tbm' },
	    "List of time intervals into which this occurrence or collection would be placed",
	    "according to the C<B<major>> timerule, or - if the range is too large.",
	{ output => 'time_buffer', com_name => 'tbb' },
	    "List of time intervals into which this occurrence or collection would be placed",
	    "according to the C<B<buffer>> timerule, or - if the range is too large.",
	{ output => 'time_overlap', com_name => 'tbo' },
	    "List of time intervals into which this occurrence or collection would be placed",
	    "according to the C<B<overlap>> timerule.");
    
    $ds->define_block('1.2:colls:ages' => 
	{ select => ['cc.direct_ma as direct_ma_value', 'cc.direct_ma_error', 'cc.direct_ma_unit',
	  'cc.direct_ma_method', 'cc.max_ma as max_ma_value', 'cc.max_ma_error', 'cc.max_ma_unit',
	  'cc.max_ma_method', 'cc.min_ma as min_ma_value', 'cc.min_ma_error', 'cc.min_ma_unit',
	  'cc.min_ma_method' ], tables => 'cc' },
	{ output => 'direct_ma_value', com_name => 'agd', data_type => 'dec' },
	    "The direct age (if any) determined for this collection.",
	{ output => 'direct_ma_error', com_name => 'agdc', data_type => 'dec' },
	    "The uncertainty in the direct age measurement",
	{ output => 'direct_ma_unit', com_name => 'agdu' },
	    "The unit for the direct age and uncertainty. Values are: B<Ma>, B<Ka>, B<YBP>.",
	{ output => 'direct_ma_method', com_name => 'agdm' },
	    "The method by which the direct age was obtained.",
	{ output => 'max_ma_value', com_name => 'agb', data_type => 'dec' },
	    "The maximum age (if any) determined for this collection.",
	{ output => 'max_ma_error', com_name => 'agbc', data_type => 'dec' },
	    "The uncertainty in the maximum age measurement",
	{ output => 'max_ma_unit', com_name => 'agbu' },
	    "The unit for the maximum age and uncertainty. Values are the same as for B<adu>.",
	{ output => 'max_ma_method', com_name => 'agbm' },
	    "The method by which the maximum age was obtained.",
	{ output => 'min_ma_value', com_name => 'agt', data_type => 'dec' },
	    "The minimum age (if any) determined for this collection.",
	{ output => 'min_ma_error', com_name => 'agtc', data_type => 'dec' },
	    "The uncertainty in the minimum age measurement",
	{ output => 'min_ma_unit', com_name => 'agtu' },
	    "The unit for the minimum age and uncertainty. Values are the same as for B<adu>.",
	{ output => 'min_ma_method', com_name => 'agtm' },
	    "The method by which the minimum age was obtained.");
    
    $ds->define_block('1.2:colls:strat' =>
	{ select => ['cc.formation', 'cc.geological_group', 'cc.member'], tables => 'cc' },
	{ output => 'formation', com_name => 'sfm' },
	    "The stratigraphic formation in which the collection is located, if known",
	{ output => 'geological_group', pbdb_name => 'geological_group', com_name => 'sgr' },
	    "The stratigraphic group in which the collection is located, if known",
	{ output => 'member', com_name => 'smb' },
	    "The stratigraphic member in which the collection is located, if known");
    
    $ds->define_block('1.2:colls:stratext' =>
	{ include => '1.2:colls:strat' },
	{ select => [ qw(cc.zone_type cc.zone cc.localsection cc.localbed cc.localbedunit cc.localorder
		         cc.regionalsection cc.regionalbed cc.regionalbedunit cc.regionalorder
		         cc.stratscale cc.stratcomments) ], tables => 'cc' },
	{ output => 'stratscale', com_name => 'ssc' },
	    "The stratigraphic range covered by this collection",
	{ output => 'zone', com_name => 'szn' },
	    "The stratigraphic zone in which the collection is located, if known",
	{ output => 'zone_type', com_name => 'szt' },
	    "The type of zone specified in the previous field: ammonite, conodont, etc.",
	{ output => 'localsection', com_name => 'sls' },
	    "The local section in which the collection is located, if known",
	{ output => 'localbed', com_name => 'slb' },
	    "The local bed in which the collection is located, if known",
	{ output => 'localbedunit', com_name => 'slu' },
	    "The unit of measurement used in the designation of the local bed",
	{ output => 'localorder', com_name => 'slo' },
	    "The order in which local beds were described, if known",
	{ output => 'regionalsection', com_name => 'srs' },
	    "The regional section in which the collection is located, if known",
	{ output => 'regionalbed', com_name => 'srb' },
	    "The regional bed in which the collection is located, if known",
	{ output => 'regionalbedunit', com_name => 'sru' },
	    "The unit of measurement used in the designation of the regional bed",
	{ output => 'regionalorder', com_name => 'sro' },
	    "The order in which regional beds were described, if known",
	{ output => 'stratcomments', com_name => 'scm' },
	    "Additional comments about the stratigraphic context of the collection, if any");
    
    $ds->define_block('1.2:colls:lith' =>
	{ select => [ qw(cc.lithdescript cc.lithification cc.minor_lithology cc.lithology1
			 cc.lithification2 cc.minor_lithology2 cc.lithology2) ], tables => 'cc' },
	{ output => 'lithdescript', com_name => 'ldc' },
	    "Detailed description of the collection site in terms of lithology",
	{ output => 'lithology1', com_name => 'lt1' },
	    "The first lithology described for the collection site; the database can",
	    "represent up to two different lithologies per collection",
	{ output => 'lithadj', pbdb_name => 'lithadj1', com_name => 'la1', if_block => '1.2:colls:lithext' },
	    "Adjective(s) describing the first lithology",
	{ output => 'lithification', pbdb_name => 'lithification1', com_name => 'lf1' },
	    "Lithification state of the first lithology described for the site",
	{ output => 'minor_lithology', pbdb_name => 'minor_lithology1', com_name => 'lm1' },
	    "Minor lithology associated with the first lithology described for the site",
	{ output => 'fossilsfrom1', com_name => 'ff1', if_block => '1.2:colls:lithext' },
	    "Whether or not fossils were taken from the first described lithology",
	{ output => 'lithology2', com_name => 'lt2' },
	    "The second lithology described for the collection site, if any",
	{ output => 'lithadj2', com_name => 'la2', if_block => '1.2:colls:lithext' },
	    "Adjective(s) describing the second lithology, if any",
	{ output => 'lithification2', com_name => 'lf2' },
	    "Lithification state of the second lithology described for the site.  See above for values.",
	{ output => 'minor_lithology2', com_name => 'lm2' },
	    "Minor lithology associated with the second lithology described for the site, if any",
	{ output => 'fossilsfrom2', com_name => 'ff2', if_block => '1.2:colls:lithext' },
	    "Whether or not fossils were taken from the second described lithology");
    
    $ds->define_block('1.2:colls:lithext' =>
	{ select => [ qw(cc.lithadj cc.fossilsfrom1 cc.lithadj2 cc.fossilsfrom2) ], 
	  tables => 'cc' },
	{ include => '1.2:colls:lith' });
    
    $ds->define_block('1.2:colls:env' =>
	{ select => [ qw(cc.environment) ], tables => 'cc' },
	{ output => 'environment', com_name => 'env', not_block => '1.2:colls:geo' },
	    "The paleoenvironment associated with the collection site");
    
    $ds->define_block('1.2:colls:taphonomy' =>
	{ select => [ qw(cc.pres_mode cc.spatial_resolution cc.temporal_resolution cc.lagerstatten
			cc.concentration cc.orientation cc.preservation_quality cc.bioerosion
			cc.abund_in_sediment cc.sorting cc.fragmentation cc.encrustation
			cc.preservation_comments) ], tables => 'cc' },
	{ output => 'pres_mode', com_name => 'tpm' },
	    "This field reports the modes of preservation, occurrence, and mineralization",
	    "from the 'Preservation' tab on the PBDB collection form.",
	{ output => 'preservation_quality', com_name => 'tpq' },
	    "Quality of the anatomical detail preserved.",
	{ output => 'spatial_resolution', com_name => 'tps' },
	    "Spatial resolution of the preservation information.",
	{ output => 'temporal_resolution', com_name => 'tpt' },
	    "Temporal resolution of the preservation information.",
	{ output => 'lagerstatten', com_name => 'tpl' },
	    "Type of lagerstätten found in this collection.",
	{ output => 'concentration', com_name => 'tpc' },
	    "Degree of concentration of the fossils found in this collection.",
	{ output => 'orientation', com_name => 'tpo' },
	    "Orientation of the fossil(s) found in this collection.",
	{ output => 'abund_in_sediment', com_name => 'tpa' },
	    "Abundance in sediment",
	{ output => 'sorting', com_name => 'tpr' },
	    "Degree of size sorting",
	{ output => 'fragmentation', com_name => 'tpf' },
	    "Degree of fragmentation",
	{ output => 'bioerosion', com_name => 'tpb' },
	    "Degree of bioerosion",
	{ output => 'encrustation', com_name => 'tpe' },
	    "Degree of encrustation",
	{ output => 'preservation_comments', com_name => 'pcm' },
	    "Preservation comments, if any.");
    
    $ds->define_block('1.2:colls:components' =>
	{ select => [ qw(cc.assembl_comps cc.articulated_parts cc.associated_parts
			 cc.common_body_parts cc.rare_body_parts cc.feed_pred_traces
			 cc.artifacts cc.component_comments) ], tables => 'cc' },
	{ output => 'assembl_comps', com_name => 'cps', pbdb_name => 'size_classes' },
	    "The size classes found in this collection.  The value of this field",
	    "will be one or more of: C<B<macrofossils>, C<B<mesofossils>>, C<B<microfossils>>.",
	{ output => 'articulated_parts', com_name => 'cpa' },
	    "The prevalence of articulated body parts in this collection.",
	{ output => 'associated_parts', com_name => 'cpb' },
	    "The prevalence of associated body parts in this collection.",
	{ output => 'common_body_parts', com_name => 'cpc' },
	    "A list of body parts that are common in this collection.",
	{ output => 'rare_body_parts', com_name => 'cpd' },
	    "A list of body parts that are rare in this collection.",
	{ output => 'feed_pred_traces', com_name => 'cpt' },
	    "A list of feeding/predation traces found in this collection, if any.",
	{ output => 'artifacts', com_name => 'cpf' },
	    "A list of artifacts found in this collection, if any.",
	{ output => 'component_comments', com_name => 'acm' },
	    "Component comments, if any.");
    
    $ds->define_block('1.2:colls:geo' =>
	{ select => [ qw(cc.environment cc.tectonic_setting cc.geology_comments) ], 
	  tables => 'cc' },
	{ output => 'environment', com_name => 'env' },
	    "The paleoenvironment of the collection site",
	{ output => 'tectonic_setting', com_name => 'tec' },
	    "The tectonic setting of the collection site",
	{ output => 'geology_comments', com_name => 'gcm' },
	    "General comments about the geology of the collection site");
    
    $ds->define_block('1.2:colls:methods' => 
	{ select => [ 'cc.collection_type', 'cc.coll_meth as collection_methods', 'cc.museum',
		      'cc.collection_coverage', 'cc.collection_size', 'cc.collection_size_unit',
		      'cc.rock_censused', 'cc.rock_censused_unit',
		      'cc.collectors', 'cc.collection_dates', 'cc.collection_comments',
		      'cc.taxonomy_comments' ],
	  tables => 'cc' },
	{ set => '*', code => \&process_methods }, 
	{ output => 'collection_type', com_name => 'cct' },
	    "The type or purpose of the collection.",
	{ output => 'collection_methods', com_name => 'ccx' },
	    "The method or methods employed.",
	{ output => 'museum', com_name => 'ccu' },
	    "The museum or museums which hold the specimens.",
	{ output => 'collection_coverage', com_name => 'ccv' },
	    "Fossils that were present but not specifically listed.",
	{ output => 'collection_size', com_name => 'ccs' },
	    "The number of fossils actually collected.",
	{ output => 'rock_censused', com_name => 'ccr' },
	    "The amount of rock censused.",
	{ output => 'collectors', com_name => 'ccc' },
	    "Names of the collectors.",
	{ output => 'collection_dates', com_name => 'ccd' },
	    "Dates on which the collection was done.",
	{ output => 'collection_comments', com_name => 'ccm' },
	    "Comments about the collecting methods.",
	{ output => 'taxonomy_comments', com_name => 'tcm' },
	    "Comments about the taxonomy of what was found.");
    
    $ds->define_block('1.2:colls:resgroup' =>
	{ select => [ 'cc.research_group' ],
	  tables => 'cc' },
	{ output => 'research_group', com_name => 'rgp' },
	    "The research group(s), if any, associated with this collection.");
    
    $ds->define_block('1.2:colls:secref' =>
	{ select => ['group_concat(distinct sr.reference_no order by sr.reference_no) ' .
		     'as reference_nos'],
	  tables => 'sr' });

    $ds->define_block('1.2:colls:container' =>
	{ select => ['ccs.collection_name as container_name'],
	  tables => 'ccs' },
	{ set => '*', code => \&fetch_subset_collections },
	{ output => 'container_name', com_name => 'ctnm' },
	    "If this collection is a subset of another one, this field provides the name of",
	    "the containing collection.",
	{ output => 'contains_collections', com_name => 'ctcc', sub_record => '1.2:colls:subset' },
	    "If this collection contains others, this field provides a list of their names",
	    "and identifiers.");

    $ds->define_block('1.2:colls:subset' => 
	{ output => 'collection_no', com_name => 'cid' },
	    "The identifier of a subset collection",
	{ output => 'collection_name', com_name => 'nam' },
	    "The name of a subset collection");
    
    $ds->define_block('1.2:colls:full_info' =>
	{ include => '1.2:colls:loc' },
	{ include => '1.2:colls:paleoloc' },
	{ include => '1.2:colls:prot' },
	{ include => '1.2:colls:ages' },
	{ include => '1.2:colls:stratext' },
	{ include => '1.2:colls:lithext' },
	{ include => '1.2:colls:geo' },
	{ include => '1.2:colls:components' },
	{ include => '1.2:colls:taphonomy' },
	{ include => '1.2:colls:methods' },
	{ include => '1.2:colls:resgroup' },
	{ include => '1.2:refs:attr' });
    
    $ds->define_block('1.2:colls:edit_info' =>
        { select => ['r.reference_no', 'r.comments as r_comments',
		   'r.author1init as r_ai1', 'r.author1last as r_al1', 'r.author2init as r_ai2', 
		   'r.author2last as r_al2', 'r.otherauthors as r_oa', 'r.pubyr as r_pubyr', 
		   'r.reftitle as r_reftitle', 'r.pubtitle as r_pubtitle',
		   'r.publisher as r_publisher', 'r.pubcity as r_pubcity',
		   'r.editors as r_editor', 'r.pubvol as r_pubvol', 'r.pubno as r_pubno', 
		   'r.firstpage as r_fp', 'r.lastpage as r_lp', 'r.publication_type as r_pubtype', 
		   'r.language as r_language', 'r.doi as r_doi', 'r.isbn as r_isbn'],
	  tables => ['r'] },
        { set => 'formatted', from => '*', code => \&PB2::ReferenceData::format_reference },
	{ output => 'formatted', com_name => 'ref' },
	    "The primary reference for the collection, formatted for display",
	{ include => '1.2:colls:container' },
	{ include => '1.2:colls:locext' },
	{ include => '1.2:colls:ages' },
	{ include => '1.2:colls:stratext' },
	{ include => '1.2:colls:lithext' },
	{ include => '1.2:colls:geo' },
	{ include => '1.2:colls:taphonomy' },
	{ include => '1.2:colls:components' },
	{ include => '1.2:colls:methods' },
	{ include => '1.2:colls:resgroup' },
	{ include => '1.2:refs:attr' },
	{ include => '1.2:colls:secref' },
	{ include => '1.2:common:entname' },
	{ include => '1.2:common:crmod' });
    
    # Then define an output block for displaying stratigraphic results
    
    $ds->define_block('1.2:strata:basic' =>
	{ select => ['max(c.early_age) as max_ma', 'min(c.late_age) as min_ma',
		     'count(*) as n_colls', 'sum(cs.n_occs) as n_occs', 
		     'group_concat(distinct cs.cc) as cc_list',
		     'group_concat(distinct cs.lithology) as lithology']},
	{ output => 'record_type', com_name => 'typ', value => 'str' },
	    "The type of this record: 'str' for a stratum",
	{ output => 'grp', com_name => 'sgr', pbdb_name => 'group' },
	    "The stratigraphic group associated with this stratum, if any.",
	{ output => 'formation', com_name => 'sfm' },
	    "The stratigraphic formation associated with this stratum, if any.",
	{ output => 'member', com_name => 'smb' },
	    "The stratigraphic member associated with this stratum, if any.",
	{ output => 'lithology', com_name => 'lth' },
	    "The litholog(ies) recorded for this stratum in the database, if any.",
        { output => 'max_ma', com_name => 'eag', data_type => 'dec' },
	    "The early bound of the geologic time range associated with the selected",
	    "occurrences (in Ma)",
	{ output => 'min_ma', com_name => 'lag', data_type => 'dec' },
	    "The late bound of the geologic time range associated with the selected",
	    "occurrences (in Ma)",
	{ set => '*', code => \&fixTimeOutput },
	{ output => 'cc_list', com_name => 'cc2' },
	    "A comma-separated list of the country codes in which this stratum is found",
	{ output => 'n_colls', com_name => 'nco', data_type => 'pos' },
	    "The number of fossil collections in the database that are associated with this stratum.",
	    "Note that if your search is limited to a particular geographic area, then",
	    "only collections within the selected area are counted.",
	{ output => 'n_occs', com_name => 'noc', data_type => 'pos' },
	    "The number of fossil occurrences in the database that are associated with this stratum.",
	    "The above note about geographic area selection also applies.");
    
    # [Changed by Claude under the guidance of Michael McClennen: 'max_ma' is the greatest
    # early age. It was the least, so that occs/strata gave the early bound of the
    # youngest collection.]
    
    $ds->define_block('1.2:strata:occs' =>
	{ select => ['count(distinct c.collection_no) as n_colls',
		     'count(*) as n_occs', 'cs.grp', 'cs.formation', 'cs.member',
		     'max(c.early_age) as max_ma', 'min(c.late_age) as min_ma',
		     'group_concat(distinct cs.cc) as cc_list',
		     'group_concat(distinct cs.lithology) as lithology'],
	  tables => [ 'cs' ] },
	{ output => 'record_type', com_name => 'typ', value => 'str' },
	    "The type of this record: 'str' for a stratum",
	{ output => 'grp', com_name => 'sgr', pbdb_name => 'group' },
	    "The name of the group in which occurrences were found",
	{ output => 'formation', com_name => 'sfm' },
	    "The name of the formation in which occurences were found",
	{ output => 'member', com_name => 'smb' },
	    "The name of the member in which occurrences were found",
	{ output => 'lithology', com_name => 'lth' },
	    "The litholog(ies) recorded for this stratum in the database, if any.",
	{ output => 'max_ma', com_name => 'eag', data_type => 'dec' },
	    "The early bound of the geologic time range associated with the selected occurrences (in Ma)",
	{ output => 'min_ma', com_name => 'lag', data_type => 'dec' },
	    "The late bound of the geologic time range associated with the selected occurrences (in Ma)",
	{ set => '*', code => \&fixTimeOutput },
	{ output => 'cc_list', com_name => 'cc2' },
	    "A comma-separated list of the country codes in which this stratum is found",
	{ output => 'n_colls', com_name => 'nco', data_type => 'pos' },
	    "The number of fossil collections in the database from this",
	    "stratum that contain occurrences from the selected set and",
	    "are listed as being part of this stratum",
	{ output => 'n_occs', com_name => 'noc', data_type => 'pos' },
	    "The number of fossil occurrences in the database that are",
	    "listed as being part of this stratum");
    
    $ds->define_block('1.2:strata:coords' =>
	{ select => [ 'min(c.lat) as min_lat', 'min(c.lng) as min_lng',
		      'max(c.lat) as max_lat', 'max(c.lng) as max_lng' ] },
	{ output => 'min_lng', com_name => 'lx1', pbdb_name => 'lng_min', data_type => 'dec' },
	    "The minimum longitude for selected occurrences in this stratum",
	{ output => 'max_lng', com_name => 'lx2', pbdb_name => 'lng_max', data_type => 'dec' },
	    "The maximum longitude for selected occurrences in this stratum",
	{ output => 'min_lat', com_name => 'ly1', pbdb_name => 'lat_min', data_type => 'dec' },
	    "The minimum latitude for selected occurrences in this stratum",
	{ output => 'max_lat', com_name => 'ly2', pbdb_name => 'lat_max', data_type => 'dec' },
	    "The maximum latitude for selected occurrences in this stratum");
    
    # $ds->define_block('1.2:strata:gplates' =>
    # 	{ select => [ 'group_concat(distinct c.g_plate_no) as gplate_no' ] },
    # 	{ output => 'gplate_no', com_name => 'gpl' },
    # 	    "The identifier(s) of the geological plate(s) on which the selected",
    # 	    "occurrences in this stratum lie, from the GPlates model.");
    
    # $ds->define_block('1.2:strata:splates' =>
    # 	{ select => [ 'group_concat(distinct c.s_plate_no) as splate_no' ] },
    # 	{ output => 'splate_no', com_name => 'scp' },
    # 	    "The identifier(s) of the geological plate(s) on which the selected",
    # 	    "occurrences in this stratum lie, from the Scotese model.");
    
    $ds->define_block('1.2:strata:auto' =>
	# [Changed by Claude under the guidance of Michael McClennen: the counts are added
	# up over the countries, which have a row each. One country's counts were
	# reported.]
	{ select => [ 'name', 'rank', 'sum(n_colls) as n_colls', 'sum(n_occs) as n_occs',
		      'group_concat(distinct cc) as cc_list' ] },
	{ output => 'record_type', com_name => 'typ', value => 'str' },
	    "The type of this record: 'str' for a stratum",
	{ output => 'name', com_name => 'nam' },
	    "The name of a matching stratum",
	{ output => 'rank', com_name => 'rnk', pbdb_name => 'type' },
	    "The rank of the stratum: Grp, Fm, or Mbr.",
	{ output => 'cc_list', com_name => 'cc2' },
	    "The country or countries in which this stratum lies, as ISO-3166 country codes.",
	{ output => 'n_colls', com_name => 'nco', data_type => 'pos' },
	    "The number of fossil collections in the database that are associated with this stratum.",
	    "Note that if your search is limited to a particular geographic area, then",
	    "only collections within the selected area are counted.",
	{ output => 'n_occs', com_name => 'noc', data_type => 'pos' },
	    "The number of fossil occurrences in the database that are associated with this stratum.",
	    "The above note about geographic area selection also applies.");
    
    # And a block for basic geographic summary cluster info
    
    $ds->define_block( '1.2:colls:summary' =>
      { select => ['s.bin_id', 's.n_colls', 's.n_occs', 's.lat', 's.lng'] },
      { set => '*', code => \&process_summary_ids },
      { output => 'bin_id', com_name => 'oid' }, 
	  "A unique identifier for the cluster.",
      { output => 'bin_id_3', com_name => 'lv3', if_block => 'bin' },
	  "The identifier of the containing level-3 cluster, if any",
      { output => 'bin_id_2', com_name => 'lv2', if_block => 'bin' }, 
	  "The identifier of the containing level-2 cluster, if any",
      { output => 'bin_id_1', com_name => 'lv1', if_block => 'bin' }, 
	  "The identifier of the containing level-1 cluster, if any",
      { output => 'record_type', com_name => 'typ', value => $IDP{CLU} },
	  "The type of this object: C<$IDP{CLU}> for a collection cluster",
      { output => 'n_colls', com_name => 'nco', data_type => 'pos' },
	  "The number of collections from the selected set that map to this cluster",
      { output => 'n_occs', com_name => 'noc', data_type => 'pos' },
	  "The number of occurrences from the selected set that map to this cluster",
      { output => 'lng', com_name => 'lng', data_type => 'dec' },
	  "The longitude of the centroid of this cluster",
      { output => 'lat', com_name => 'lat', data_type => 'dec' },
	  "The latitude of the centroid of this cluster");
    
    # Plus one for summary cluster extent
    
    $ds->define_block( '1.2:colls:ext' =>
      { select => ['s.lng_min', 'lng_max', 's.lat_min', 's.lat_max', 's.std_dev'] },
      { output => 'lng_min', com_name => 'lx1', pbdb_name => 'min_lng', data_type => 'dec' },
	  "The mimimum longitude for collections in this cluster",
      { output => 'lng_max', com_name => 'lx2', pbdb_name => 'max_lng', data_type => 'dec' },
	  "The maximum longitude for collections in this cluster",
      { output => 'lat_min', com_name => 'ly1', pbdb_name => 'min_lat', data_type => 'dec' },
	  "The mimimum latitude for collections in this cluster",
      { output => 'lat_max', com_name => 'ly2', pbdb_name => 'max_lat', data_type => 'dec' },
	  "The maximum latitude for collections in this cluster",
      { output => 'std_dev', com_name => 'std' },
	  "The standard deviation of the coordinates in this cluster");
    
    # Finally, define rulesets to interpret the parmeters used with operations
    # defined by this class.
    
    $ds->define_set('1.2:colls:order' =>
	{ value => 'id.asc', undocumented => 1 },
	{ value => 'id.desc', undocumented => 1 },
	{ value => 'id' },
	    "Results are ordered by collection identifier, lowest to highest unless you add C<.desc>",
	{ value => 'name.asc', undocumented => 1 },
	{ value => 'name.desc', undocumented => 1 },
	{ value => 'name' },
	    "Results are ordered by collection name, sorted alphabetically",
	{ value => 'ref.asc', undocumented => 1 },
	{ value => 'ref.desc', undocumented => 1 },
	{ value => 'ref' },
	    "Results are ordered by reference identifier, lowest to highest unless you add C<.desc>",
	# [Added by Claude under the guidance of Michael McClennen: 'max_ma' and 'min_ma',
	# as for occurrences. The collections app sends them, and got a 400 response.]
	{ value => 'max_ma.asc', undocumented => 1 },
	{ value => 'max_ma.desc', undocumented => 1 },
	{ value => 'max_ma' },
	    "Results are ordered chronologically by early age bound, oldest to youngest unless",
	    "you add C<.asc>. This is the same as B<C<earlyage>>.",
	{ value => 'min_ma.asc', undocumented => 1 },
	{ value => 'min_ma.desc', undocumented => 1 },
	{ value => 'min_ma' },
	    "Results are ordered chronologically by late age bound, oldest to youngest unless",
	    "you add C<.asc>. This is the same as B<C<lateage>>.",
	{ value => 'earlyage.asc', undocumented => 1 },
	{ value => 'earlyage.desc', undocumented => 1 },
	{ value => 'earlyage' },
	    "Results are ordered chronologically by early age bound, oldest to youngest unless",
	    " you add C<.asc>",
	{ value => 'lateage.asc', undocumented => 1 },
	{ value => 'lateage.desc', undocumented => 1 },
	{ value => 'lateage' },
	    "Results are ordered chronologically by late age bound, oldest to youngest unless",
	    "you add C<.asc>",
	{ value => 'agespread.asc', undocumented => 1 },
	{ value => 'agespread.desc', undocumented => 1 },
	{ value => 'agespread' },
	    "Results are ordered based on the difference between the early and late age bounds",
	    "starting the largest spread (least precise temporal resolution) unless you add C<.asc>",
	{ value => 'formation.asc', undocumented => 1 },
	{ value => 'formation.desc', undocumented => 1 },
	{ value => 'formation' },
	    "Results are ordered by the stratigraphic formation in which they were found,",
	    "sorted alphabetically.",
	{ value => 'stratgroup.asc', undocumented => 1 },
	{ value => 'stratgroup.desc', undocumented => 1 },
	{ value => 'stratgroup' },
	    "Results are ordered by the stratigraphic group in which they were found,",
	    " sorted alphabetically.",
	{ value => 'member.asc', undocumented => 1 },
	{ value => 'member.desc', undocumented => 1 },
	{ value => 'member' },
	    "Results are ordered by the stratigraphic member in which they were found,",
	    "sorted alphabetically.",
	{ value => 'country.asc', undocumented => 1 },
	{ value => 'country.desc', undocumented => 1 },
	{ value => 'country' },
	    "Results are ordered by country, state/province, county/region, sorted alphabetically.",
	{ value => 'distance.asc', undocumented => 1 },
	{ value => 'distance.desc', undocumented => 1 },
	{ value => 'distance' },
	    "This value is only valid if B<C<latmin>>, B<C<latmax>>, B<C<lngmin>>, and",
	    "B<C<lngmax>> are also specified. Collections are sorted in order of distance",
	    "from the central point of this area.",
	{ value => 'occs.asc', undocumented => 1 },
	{ value => 'occs.desc', undocumented => 1 },
	{ value => 'occs' },
	    "Results are ordered by the number of occurrences, highest to lowest unless you add",
	    "C<.asc>",
	# { value => 'plate.asc', undocumented => 1 },
	# { value => 'plate.desc', undocumented => 1 },
	# { value => 'plate' },
	#     "Results are ordered by the geological plate on which they are located, sorted numerically by identifier.",
	{ value => 'created.asc', undocumented => 1 },
	{ value => 'created.desc', undocumented => 1 },
	{ value => 'created' },
	    "Results are ordered by the date the record was created, most recent first",
	    "unless you add C<.asc>.",
	{ value => 'modified.asc', undocumented => 1 },
	{ value => 'modified.desc', undocumented => 1 },
	{ value => 'modified' },
	    "Results are ordered by the date the record was last modified",
	    "most recent first unless you add C<.asc>");
    
    $ds->define_set('1.2:occs:abund_type' =>
	{ value => 'count' },
	    "Select only occurrences with an abundance type of 'individuals', 'specimens'",
	    "'grid-count', 'elements', or 'fragments'",
	{ value => 'coverage' },
	    "Select only occurrences with an abundance type of '%-...'",
	{ value => 'any' },
	    "Select only occurrences with some type of abundance information");
    
    $ds->define_set('1.2:occs:ident_type' =>
	{ value => 'latest' },
	    "Select only the latest identification of each occurrence, and",
	    "ignore any previous ones.  This is the default.",
	{ value => 'orig' },
	    "Select only the original identification of each occurrence, and",
	    "ignore any later ones.",
	{ value => 'reid' },
	    "Select all identifications of occurrences that have been reidentified,",
	    "including the original.  Ignore occurrences for which no",
	    "reidentification has been entered in the database.  This may",
	    "result in multiple records being returned each occurrence.",
	    "I<Note, however, that if you also specify a taxon name then identifications",
	    "that do not fall under that name will be ignored unless you also specify the",
	    "parameter B<C<all_idents>>.>",
	{ value => 'all' },
	    "Select every identification that matches the other",
	    "query parameters.  This may result in multiple records being",
	    "returned for a given occurrence.  See also the note given for",
	    "C<B<reid>> above.");
    
    $ds->define_set('1.2:occs:ident_single' =>
	{ value => 'orig' },
	    "Select the original identification of the specified occurrence.",
	{ value => 'latest' },
	    "Select the latest identification of the specified occurrence.");
    
    $ds->define_set('1.2:colls:agetypes' => 
	{ value => 'direct' },
	    "Select collections that specify a direct age.",
	{ value => 'max' },
	    "Select collections that specify a maximum age.",
	{ value => 'min' },
	    "Select collections that specify a minimum age.",
	{ value => 'any' },
	    "Select all of these.");
    
    # $ds->define_set('1.2:occs:ident_qualification' =>
    # 	{ value => 'any' },
    # 	    "Select all occurrences regardless of modifiers.  This is the default.",
    # 	{ value => 'certain' },
    # 	    "Exclude all occurrences marked with any of the following modifiers:",
    # 	    "C<aff.> / C<cf.> / C<?> / C<\"\"> / C<informal> / C<sensu lato>.",
    # 	{ value => 'genus_certain' },
    # 	    "Like C<B<certain>>, but look only at the genus/subgenus and ignore species modifiers.",
    # 	{ value => 'uncertain' },
    # 	    "Select only occurrences marked with one of the following modifiers:",
    # 	    "C<aff.> / C<cf.> / C<?> / C<\"\"> / C<sensu lato> / C<informal>.",
    # 	{ value => 'new' },
    # 	    "Select only occurrences marked with one of the following:",
    # 	    "C<n. gen.> / C<n. subgen.> / C<n. sp.>");
    
    $ds->define_set('1.2:colls:pgmodel');
    
    # Fill in the values for 1.2:colls:pgmodel using $PCOORD_MODELS from ConfigData.
    
    if ( ref $PB2::ConfigData::PCOORD_MODELS eq 'ARRAY' )
    {
	foreach my $entry ( @$PB2::ConfigData::PCOORD_MODELS )
	{
	    my $value = $entry->{code};
	    my $name = $entry->{name};
	    my $description = $entry->{description};
	    
	    $PCOORD_ALIAS{$value} = $name;
	    $PCOORD_DEFAULT ||= $value;
	    
	    $ds->add_to_set('1.2:colls:pgmodel', { value => $value }, $description);
	}
	
	# $ds->add_to_set('1.2:colls:pgmodel', { value => 'all' }, "Include data from all
	# models");
    }
    
	# { value => 'scotese' },
	#     "Use the paleogeographic model defined by L<C. R. Scotese|http://scotese.com/> (2002), which is the",
	#     "one that this database has been using historically.",
	# { value => 'gplates' },
	#     "Use the paleogeographic model defined by the GPlates software from the",
	#     "L<EarthByte group|http://www.earthbyte.org/>.  By default, the coordinates",
	#     "for each collection are calculated at the midpoint of its age range.",
	# { value => 'gp_early' },
	#     "Use the GPlates model, calculating the rotations at the early end of each",
	#     "collection's age range",
	# { value => 'gp_mid' },
	#     "A synonym for the value C<gplates>.",
	# { value => 'gp_late' },
	#     "Use the GPlates model, calculating the rotations at the late end of each",
	#     "collection's age range");
    
    $ds->define_set('1.2:colls:pgselect' => 
	{ value => 'early' },
	    "Show the paleocoordinates for the beginning of each collection's age range",
	{ value => 'mid' },
	    "Show the paleocoordinates for the midpoint of each collection's age range",
	{ value => 'late' },
	    "Show the paleocoordinates for the end of each collection's age range");
#	{ value => 'all' },
#	    "Show all of these");
    
    $ds->define_set('1.2:colls:envtype' =>
	{ value => 'terrestrial' },
	    "Any terrestrial environment",
	{ value => 'lacustrine' },
	    "Lacustrine",
	{ value => 'fluvial' },
	    "Fluvial",
	{ value => 'karst' },
	    "Karst",
	{ value => 'glacial' },
	    "Glacial",
	{ value => 'terrother' },
	    "Other terrestrial",
	{ value => 'terrindet' },
	    "Terrestrial indet.",
	{ value => 'marine' },
	    "Any marine environment",
	{ value => 'carbonate' },
	    "Carbonate marine",
	{ value => 'silicic' },
	    "Siliciclastic marine",
	{ value => 'marginal' },
	    "Marginal marine",
	{ value => 'reef' },
	    "Any reef",
	{ value => 'stshallow' },
	    "Shallow subtidal",
	{ value => 'stdeep' },
	    "Deep subtidal",
	{ value => 'offshore' },
	    "Offshore",
	{ value => 'slope' },
	    "Slope",
	{ value => 'basin' },
	    "Basin",
	{ value => 'marindet' },
	    "Marine indet.",
	{ value => 'unknown' },
	    "Environment not recorded");
     
    $ds->define_ruleset('1.2:main_selector' =>
	{ param => 'clust_id', valid => VALID_IDENTIFIER('CLU'), list => ',' },
	    "Return only records associated with the specified geographic clusters.",
			"You may specify one or more cluster ids, separated by commas.",
	{ param => 'ref_id', valid => VALID_IDENTIFIER('REF'), list => ',', bad_value => '0',
	  alias => ['reference_id', 'reference_no'] },
	    "Return only records associated with the specified bibliographic",
	    "reference(s).",
	{ param => 'coll_match', valid => ANY_VALUE, 
	  alias => ['collection_name','collection_match'] },
	    "A string which will be matched against the C<collection_name> and",
	    "C<collection_aka> fields.  Records will be returned only if they belong to a",
	    "matching collection.  This string may contain the wildcards C<%> and C<_>.",
	{ param => 'coll_re', valid => ANY_VALUE },
	    "This is like B<C<coll_match>>, except that it takes a regular expression.",
	    "You can specify two or more alternatives separated by",
	    "the vertical bar character C<|>, and you can use all of the other standard",
	    "regular expression syntax including the backslash C<\\>.",
	{ at_most_one => [ 'coll_match', 'coll_re' ] },
	{ param => 'coll_range', valid => ANY_VALUE },
	    "You can use this parameter to specify one or more collection numbers or",
	    "ranges of collection numbers. All collections within those ranges which",
	    "match the other parameters will be returned.",
	{ param => 'research_group', valid => ANY_VALUE },
	    "Return only records associated with the specified research group.",
	{ param => 'base_name', valid => \&PB2::TaxonData::validNameSpec },
	    "Return only records associated with the specified taxonomic name(s),",
	    "I<including all subtaxa and synonyms>.  You may specify multiple names, separated",
	    "by commas.  You may append one or more exclusions",
	    "to any name, using the C<^> character.  For example, C<Osteichthyes^Tetrapoda> would select",
	    "the fish excluding the tetrapods.",
	{ param => 'taxon_name', valid => \&PB2::TaxonData::validNameSpec },
	    "Return only records associated with the specified taxonomic name(s),",
	    "I<including any synonyms>.",
	    "You may specify multiple names, separated by commas.  Names may",
	    "include wildcards, but if more than one name matches then only the",
	    "one with the largest number of occurrences in the database will be used.",
	{ param => 'match_name', valid => \&PB2::TaxonData::validNameSpec },
	    "Return only records associated with the specified taxonomic name(s).",
	    "You may specify multiple names, separated by commas.  Names may include",
	    "the wildcards C<%> and C<_>, and occurrences associated with all matching names will",
	    "be returned.  Synonyms will be ignored.  This is a syntactic rather",
	    "than a taxonomic match.",
	# { param => 'match_ident', valid => ANY_VALUE },
	#     "Return only records whose identification matches the specified name(s).",
	#     "You may specify multiple names, separated by commas.  Names may include",
	#     "the wildcards C<%> and C<_>.  This parameter differs from C<B<match_name>>",
	#     "in that its value is matched against the exact identification as opposed",
	#     "to the corresponding record from the taxonomy table.  This allows you, for example, to",
	#     "select identifications using old combinations that are no longer accepted.",
	{ optional => 'immediate', valid => FLAG_VALUE },
	    "You may specify this parameter along with F<base_name>, F<base_id>, or F<taxon_name>.",
	    "If you do, then synonyms of the specified name(s) will",
	    "be ignored.  No value is necessary for this parameter, just include the parameter name.",
	{ optional => 'as_entered', valid => FLAG_VALUE },
	    "You may specify this parameter along with F<base_name>, F<base_id>, F<taxon_name>,",
	    "or F<taxon_id>. If you do, then only occurrences or reidentifications that are",
	    "identified with this exact name will be selected.",
	{ param => 'base_id', valid => VALID_IDENTIFIER('TID'), list => ',' },
	    "Return only records associated with the specified taxa,",
	    "I<including all subtaxa and synonyms>.  You may specify multiple taxon identifiers,",
	    "separated by commas.  Note that you may specify at most one of B<C<taxon_name>>,",
	    "B<< C<taxon_id> >>, B<C<< base_name >>>, B<C<base_id>>.",
	{ param => 'taxon_id', valid => VALID_IDENTIFIER('TID'), list => ','},
	    "Return only records associated with the specified taxa, not including",
	    "subtaxa or synonyms.  You may specify multiple taxon identifiers, separated by commas.",
	{ at_most_one => ['taxon_name', 'taxon_id', 'base_name', 'base_id'] },
	{ optional => 'exclude_id', valid => VALID_IDENTIFIER('TID'), list => ','},
	    "Exclude any records whose associated taxonomic name is a child of the given name or names,",
	    "specified by taxon identifier.  This is an alternative to the use of the C<^> character",
	    "in names.",
	{ param => 'idreso', valid => '1.2:taxa:resolution', alias => 'taxon_reso' },
	    "Select only occurrences that are identified to the specified taxonomic",
	    "resolution, and possibly lump together occurrences of the same genus or",
	    "family.  Accepted values are:",
	{ optional => 'idtype', valid => '1.2:occs:ident_type', alias => ['ident', 'ident_type'] },
	    "This parameter specifies how re-identified occurrences should be treated.",
	    "Allowed values include:",
	{ optional => 'idqual', valid => '1.2:taxa:ident_qualification' },
	    "This parameter selects or excludes occurrences based on their taxonomic modifiers.",
	    "Allowed values include:",
	{ optional => 'idmod', valid => ANY_VALUE },
	    "This parameter selects or excludes occurrences based on any combination of",
	    "taxonomic modifiers.  You can use this parameter and/or C<B<idgen>> and C<B<idspc>>",
	    "if you need to select a combination of modifiers not available through C<B<idqual>>.",
	    "You can specify one or more of the following codes, separated by commas.",
	    "If the first one is preceded by C<!> then they are excluded.",
	    "otherwise, only occurrences marked with at least one are included:", 
	    "=over",
	    "=item ng", "n. gen. / n. subgen.", "=item ns", "n. sp. / n. ssp.",
	    "=item af", "aff.", "=item cf", "cf.", "=item if", "informal",
	    "=item ss", "sensu stricto", "=item sl", "sensu lato", 
	    "=item eg", "ex gr.", "=item qm", "question mark (?)", "=item qu", "quotes (\"\")",
	    "=item va", "var", "=item fo", "forma", "=item mo", "morph", "=item mu", "mut",
	    "=item nm", "no modifiers",
	    "=back",
	{ optional => 'idgenmod', valid => ANY_VALUE },
	    "This parameter selects or excludes occurrences based on any combination of taxonomic",
	    "modifiers on the genus and/or subgenus name.  See C<B<idmod>> above.",
	{ at_most_one => ['idmod', 'idgenmod'] },
	{ optional => 'idspcmod', valid => ANY_VALUE },
	    "This parameter selects or excludes occurrences based on any combination of taxonomic",
	    "modifiers on the species name.  See C<B<idmod>> above.",
	{ at_most_one => ['idmod', 'idspcmod'] },
	{ param => 'abundance', valid => ANY_VALUE },
	    "This parameter selects only occurrences that have particular kinds of abundance",
	    "values.  Accepted values are:", $ds->document_set('1.2:occs:abund_type'),
	    "You may also append a colon followed by a decimal number.  This will select",
	    "only occurrences whose abundance is at least the specified minimum value.",
	{ param => 'lngmin', valid => COORD_VALUE('lng') },
	{ param => 'lngmax', valid => COORD_VALUE('lng') },
	    "Return only records whose present longitude falls within the given bounds.",
	    "If you specify one of these parameters then you must specify both.",
	    "If you provide bounds outside of the range -180\N{U+00B0} to 180\N{U+00B0}, they will be",
	    "wrapped into the proper range.  For example, if you specify C<lngmin=270 & lngmax=360>,",
	    "the query will be processed as if you had said C<lngmin=-90 & lngmax=0 >.  In this",
	    "case, I<all longitude values in the query result will be adjusted to fall within the actual",
	    "numeric range you specified.>",
	{ param => 'latmin', valid => COORD_VALUE('lat') },
	    "Return only records whose present latitude is at least the given value.",
	{ param => 'latmax', valid => COORD_VALUE('lat') },
	    "Return only records whose present latitude is at most the given value.",
	{ together => ['lngmin', 'lngmax'],
	  error => "you must specify both of 'lngmin' and 'lngmax' if you specify either of them" },
	{ param => 'loc', valid => ANY_VALUE },		# This should be a geometry in WKT format
	    "Return only records whose present location (longitude and latitude) falls within",
	    "the specified shape, which must be given in L<WKT|https://en.wikipedia.org/wiki/Well-known_text> format",
	    "with the coordinates being longitude and latitude values.",
	{ param => 'plate', alias => ['plate_no', 'plate_id'], list => ',' },
	    "Return only records located on the specified geological plate(s).  If the value",
	    "of this parameter starts with C<!>, then all records on the specified plates",
	    "are instead excluded.  If the value of this parameter continues with C<G>,",
	    "then the values will be interpreted as plate numbers",
	    "from the GPlates model.  If C<S>, then they will be",
	    "interpreted as plate numbers from the Scotese model.  Otherwise, they will",
	    "be interpreted according to the value of the parameter C<pgm>.",
	    "The remainder of the value must be a list of plate numbers.",
	{ optional => 'pgm', valid => $ds->valid_set('1.2:colls:pgmodel'), list => ',' },
	    "Specify which paleogeographic model(s) to use when returning paleocoordinates.",
	    "You may specify one or more from the following list, separated by commas.",
	    "If you do not specify a value for this parameter, the default model is C<B<gplates>>.",
	    $ds->document_set('1.2:colls:pgmodel'),
	{ optional => 'pgs', valid => $ds->valid_set('1.2:colls:pgselect'), list => ',' },
	    "Specify whether to return paleocoordinates from the beginning, middle, or end",
	    "of the age range for each collection. Accepted values are: B<C<early>>,",
	    "B<C<mid>>, B<C<late>>. You may specify more than one as a comma-separated list.",
	{ param => 'cc', valid => \&valid_cc, alias => 'country', list => ',', bad_value => '_' },
	    "Return only records whose location falls within the specified geographic regions.",
	    "The value of this parameter should be one or more",
	    "L<two-character country codes|http://en.wikipedia.org/wiki/ISO_3166-1_alpha-2>",
	    "and/or L<three-character continent codes|op:config.txt?show=continents> as a",
	    "comma-separated list. If the parameter value starts with C<!>, then records",
	    "falling into these regions are excluded instead of included.  Any country codes",
	    "starting with C<^> are subtracted from the filter.  For example:", "=over",
	    "=item ATA,AU", "Select occurrences from Antarctica and Australia",
	    "=item NOA,SOA,^AR,^BO", "Select occurrences from North and South America, but",
	    "not Argentina or Bolivia",
	    "=item !EUR,^IS", "Exclude occurrences from Europe, except those from Iceland",
	    "=back",
	{ param => 'country_name', valid => ANY_VALUE, list => ',', bad_value => '_' },
	    "Return only records from collections that are indicated as falling within the specified",
	    "country. This parameter takes full country names, which may include the",
	    "wildcards C<%> and C<_>.",
	{ param => 'state', valid => ANY_VALUE, list => ',', bad_value => '_',
	  alias => 'province' },
	    "Return only records from collections that are indicated as falling within the specified",
	    "state or province. This information is not recorded for all collections, and has not",
	    "been checked for accuracy. Given that state names are sometimes duplicated between",
	    "countries, it is recommended to also specify the country using the B<C<cc>> parameter.",
	    "You can also use the alias B<C<province>> for this parameter.",
	{ param => 'county', valid => ANY_VALUE, list => ',', bad_value => '_',
	  alias => 'region' },
	    "Return only records from collections that are indicated as falling within the specified",
	    "county or other sub-state administrative division. This information is not recorded",
	    "for all collections, and has not been checked for accuracy. Given that county names are",
	    "often duplicated between states and countries, it is recommended that you also specify",
	    "the state using the B<C<state>> parameter and the country using the B<C<cc>> parameter.",
	    "You can also use the alias B<C<region>> for this parameter.",
	{ param => 'continent', valid => \&valid_continent, list => qr{[\s,]+}, bad_value => '_' },
	    "Return only records whose geographic location falls within the specified continent",
	    "or continents.",
	    "The value of this parameter should be a comma-separated list of ",
	    "L<continent codes|op:config.txt?show=continents>.  This parameter is deprecated;",
	    "use F<cc> instead.",
	{ param => 'ms_column', valid => VALID_IDENTIFIER('CLM'), list => ',' },
	    "Return only records associated with the specified Macrostrat column.",
	{ param => 'ms_unit', valid => VALID_IDENTIFIER('UNT'), list => ',' },
	    "Return only records associated with the specified Macrostrat unit.",
	{ param => 'published', valid => FLAG_VALUE },
	    "Return only records based on published sources, if the value C<YES> is given for this",
	    "parameter. If the value C<NO> is given, return only records based on unpublished data.",
	{ param => 'strat', valid => ANY_VALUE, list => ',' },
	    # [Changed by Claude under the guidance of Michael McClennen: the text says
	    # that a name may match any part of a stratum name.]
	    # [Changed by Claude under the guidance of Michael McClennen: the text says how
	    # names of different ranks are combined.]
	    "Return only records that fall within the named geological stratum or strata.  You",
	    "may specify more than one, separated by commas.  A name may match any part of a",
	    "stratum name.  Names may include the standard",
	    "SQL wildcards C<%> and C<_>, and may be followed by any of",
	    "'fm', 'gp', 'mbr'.  If none of these suffixes is given, then all matching",
	    "stratigraphic names will be selected.  A record must match one of the groups given,",
	    "one of the formations given, one of the members given, and one of the names given",
	    "without a suffix.  For example, C<Morrison fm,Brushy Basin mbr> selects records",
	    "from the Brushy Basin Member of the Morrison Formation.  If the parameter value",
	    "begins with C<!>, then records that match are excluded instead of included.",
	    "Note that this parameter is resolved through",
	    "string matching only.  Stratigraphic nomenclature is not currently standardized in",
	    "the database, so misspellings may occur.", 
	{ param => 'formation', valid => ANY_VALUE, list => ',' },
	    "Return only records that fall within the named stratigraphic formation(s).",
	    "This parameter is deprecated; use F<strat> instead.",
	{ param => 'stratgroup', valid => ANY_VALUE, list => ',' },
	    "Return only records that fall within the named stratigraphic group(s).",
	    "This parameter is deprecated; use F<strat> instead.",
	{ param => 'member', valid => ANY_VALUE, list => ',' },
	    "Return only records that fall within the named stratigraphic member(s).",
	    "This parameter is deprecated; use F<strat> instead.",
	{ param =>'lithology', valid => ANY_VALUE, list => ',' },
	    "Return only records recorded as coming from any of the specified lithologies and/or",
	    "lithology types.  If the paramter value string starts with C<!> then matching records",
	    "will be B<excluded> instead.  If the symbol C<^> occurs at the beginning of any",
	    "lithology name, then all subsequent values will be subtracted from the filter.",
	    "Example: carbonate,^bafflestone.",
	{ param => 'envtype', valid => ANY_VALUE, list => ',' },
	    "Return only records recorded as belonging to any of the specified environments",
	    "and/or environmental zones.  If the parameter value string starts with C<!> then",
	    "matching records will be B<excluded> instead.",
	    "If the symbol C<^> occurs at the beginning of any environment code, then all subsequent",
	    "values will be subtracted from the filter.  Examples: C<terr,^fluvial,lacustrine> or",
	    "C<!slope,^carbonate>.  You may specify one or more values as a comma-separated list.",
	    "These must be either specific environment values or any of the following:",
	    $ds->document_set('1.2:colls:envtype'),
	{ param => 'has_age', valid => '1.2:colls:agetypes', list => ',' },
	    "Return only records associated with a collection that has been dated. In other",
	    "words, one that has either a direct age, a maximum age, or a minimum age more",
	    "precise than the range of its assigned time interval. Accepted values include:",
	{ allow => '1.2:interval_selector' },
	{ allow => '1.2:ma_selector' },
	{ allow => '1.2:timerule_selector' });
    
    $ds->define_ruleset('1.2:colls:specifier' =>
	{ param => 'coll_id', valid => VALID_IDENTIFIER('COL'),
	  alias => ['id', 'collection_id', 'collection_no'] },
	    "The identifier of the collection you wish to retrieve (REQUIRED).  You",
	    "may instead use the parameter name B<C<id>>.");
    
    $ds->define_ruleset('1.2:colls:selector' =>
	{ param => 'coll_id', valid => VALID_IDENTIFIER('COL'), list => ',',
	  alias => ['id', 'collection_id', 'collection_no'] },
	    "A comma-separated list of collection identifiers.  The specified collections",
	    "are selected, provided they satisfy the other parameters",
	    "given with this request.  You may also use the parameter name B<C<id>>.",
	    "You can also use this parameter along with any of the other parameters",
	    "to filter a known list of collections according to other criteria.",
	{ param => 'occ_id', valid => VALID_IDENTIFIER('OCC'), list => ',',
	  alias => ['occurrence_id', 'occurrence_no'] },
	    "A comma-separated list of occurrence identifiers.  The collections associated with the",
	    "specified occurrences are selected, provided they satisfy the other parameters given",
	    "with this request.",
	# [Added by Claude under the guidance of Michael McClennen]
	{ param => 'any_ref_id', valid => VALID_IDENTIFIER('REF'), list => ',', bad_value => '0' },
	    "A comma-separated list of reference identifiers.  The collections for which any of",
	    "these is the primary reference or a secondary reference are selected, provided they",
	    "satisfy the other parameters given with this request.  The parameter B<C<ref_id>>",
	    "selects only by the primary reference.");

    $ds->define_ruleset('1.2:colls:metadata' => 
	{ param => 'metadata', valid => \&coll_metadata_value, multiple => 1 },
	    "You may specify this parameter more than once. Each value must take one of the",
	    "following forms: C<field_name:pattern>, C<field_name!:pattern>,",
	    "C<field_name~pattern>, or C<field_name!~pattern>,",
	    "where C<field_name> is the name of a collection metadata field.", 
	    "If the separator is ':', the pattern may contain the wildcards C<%> and C<_>,",
	    "and it may match any part of the field.",
	    # [Changed by Claude under the guidance of Michael McClennen: the pattern
	    # matches any part of the field, and a negated comparison also selects empty
	    # fields.]
	    "If it is '~', then the C<rlike> operator is used and the pattern is interpreted",
	    "as a regular expression (PCRE). If C<!> is present then the comparison is",
	    "negated, and collections in which the field is empty are also selected. Only",
	    "collections which match all of the specified criteria are returned."),

    $ds->define_ruleset('1.2:colls:all_records' =>
	{ param => 'all_records', valid => FLAG_VALUE },
	    "Select all collections entered in the database, subject to any other parameters",
	    "you may specify. This parameter does not require any value.");
    
    $ds->define_ruleset('1.2:colls:show' =>
	{ optional => 'show', list => ',',
	  valid => '1.2:colls:basic_map' },
	    "This parameter is used to select additional blocks of information to be returned",
	    "along with the basic record for each collection.  Its value should be",
	    "one or more of the following, separated by commas:");
    
    $ds->define_ruleset('1.2:summary_display' =>
	{ param => 'show', list => ',',
	  valid => $ds->valid_set('1.2:colls:summary_map') },
	    "This parameter is used to select additional information to be returned",
	    "along with the basic record for each cluster.  Its value should be",
	    "one or more of the following, separated by commas:",
	    $ds->document_set('1.2:colls:summary_map'),);
    
    $ds->define_ruleset('1.2:colls:single' => 
	"The following required parameter selects a record to retrieve:",
    	{ require => '1.2:colls:specifier', 
	  error => "you must specify a collection identifier, either in the URL or with " . 
	  "the 'id' parameter" },
	">>You may also use the following parameters to specify what information you wish",
	"to retrieve:",
	{ optional => 'pgm', valid => '1.2:colls:pgmodel', list => "," },
	    "Specify which paleogeographic model(s) to use when evaluating paleocoordinates.",
	    "You may specify one or more from the following list, separated by commas.",
	    "If you do not specify a value for this parameter, the default model is C<B<Scotese>>.",
    	{ allow => '1.2:colls:show' },
    	{ allow => '1.2:special_params' },
        "^You can also use any of the L<special parameters|node:special> with this request");

    $ds->define_ruleset('1.2:colls:list' => 
	"You can use the following parameter if you wish to retrieve the entire set of",
	"collection records stored in this database.  Please use this with care, since the",
	"result set will contain more than 200,000 records and will be at least 30 megabytes",
	"in size. You may also select subsets of this list by specifying some combination",
	"of the parameters listed below.",
    	{ allow => '1.2:colls:all_records' },
        ">>The following parameters can be used to query for collections by a variety of criteria.",
	"Except as noted below, you may use these in any combination.  If you do not specify",
	"B<C<all_records>>,",
	"you must specify at least one selection parameter from the following list.",
	"The parameters referring to taxonomy",
	"select those collections that contain at least one matching occurrence.",
	{ allow => '1.2:colls:selector' },
   	{ allow => '1.2:main_selector' },
	{ allow => '1.2:colls:metadata' },
	">>The following parameters can be used to filter the selection.",
	"If you wish to use one of them and have not specified any of the selection parameters",
	"listed above, use B<C<all_records>>.",
	{ allow => '1.2:common:select_colls_crmod' },
	{ allow => '1.2:common:select_colls_ent' },
	{ allow => '1.2:common:select_occs_crmod' },
	{ allow => '1.2:common:select_occs_ent' },
	{ require_any => ['1.2:colls:all_records', '1.2:colls:selector', '1.2:main_selector', 
			  '1.2:colls:metadata',
			  '1.2:interval_selector', '1.2:ma_selector', 
			  '1.2:common:select_colls_crmod', '1.2:common:select_colls_ent',
			  '1.2:common:select_occs_crmod', '1.2:common:select_occs_ent'] },
	">>The following parameters can be used to further filter the selection, based on the",
	"taxonomy of the selected occurrences.  These are only relevant if you have also specified",
	"one of the taxonomic parameters above.  In this case, collections are only selected if they",
	"contain at least one occurrence matching the specified parameters.",
	{ allow => '1.2:taxa:occ_list_filter' },
	">>The following parameters can be used to generate data archives. The easiest way to",
	"do this is by using the download generator form.",
	{ allow => '1.2:common:archive_params' },
	">>You can use the following parameters to select extra information you wish to retrieve,",
	"and the order in which you wish to get the records:",
    	{ allow => '1.2:colls:show' },
	{ optional => 'order', valid => '1.2:colls:order', split => ',' },
	    "Specifies the order in which the results are returned.  You can specify multiple",
	    "values separated by commas, and each value may be appended with C<.asc> or C<.desc>.",
	    "If no order is specified, the returned collections are displayed in the order in which",
	    "they were entered into the database.  Accepted values are:",
	{ ignore => 'level' },
    	{ allow => '1.2:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request");
    
    $ds->define_ruleset('1.2:colls:matchlocal' => 
        ">>The following parameters can be used to query for collections by a variety of criteria.",
	"You must specify at least one selection parameter from the following list.",
	"The parameters referring to taxonomy",
	"select those collections that contain at least one matching occurrence.",
	{ allow => '1.2:colls:selector' },
   	{ allow => '1.2:main_selector' },
	{ allow => '1.2:colls:metadata' },
	# [Changed by Claude under the guidance of Michael McClennen: this operation does
	# not accept 'all_records', which the text below mentioned.]
	">>The following parameters can be used to filter the selection.",
	{ allow => '1.2:common:select_colls_crmod' },
	{ allow => '1.2:common:select_colls_ent' },
	{ allow => '1.2:common:select_occs_crmod' },
	{ allow => '1.2:common:select_occs_ent' },
	{ require_any => ['1.2:colls:selector', '1.2:main_selector', 
			  '1.2:colls:metadata',
			  '1.2:interval_selector', '1.2:ma_selector', 
			  '1.2:common:select_colls_crmod', '1.2:common:select_colls_ent',
			  '1.2:common:select_occs_crmod', '1.2:common:select_occs_ent'] },
	">>The following parameters can be used to further filter the selection, based on the",
	"taxonomy of the selected occurrences.  These are only relevant if you have also specified",
	"one of the taxonomic parameters above.  In this case, collections are only selected if they",
	"contain at least one occurrence matching the specified parameters.",
	{ allow => '1.2:taxa:occ_list_filter' },
	">>You can use the following parameters to select extra information you wish to retrieve,",
	"and the order in which you wish to get the records:",
	{ optional => 'show', list => q{,}, valid => '1.2:colls:match_map' },
	    "This parameter is used to select additional blocks of information to be returned",
	    "along with the basic record for each collection.  Its value should be",
	    "one or more of the following, separated by commas:",
	{ optional => 'order', valid => '1.2:colls:order', split => ',' },
	    "Specifies the order in which the results are returned.  You can specify multiple",
	    "values separated by commas, and each value may be appended with C<.asc> or C<.desc>.",
	    "If no order is specified, the returned collections are displayed in the order in",
	    "which they were entered into the database.  Accepted values are:",
    	{ allow => '1.2:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request");
    
    $ds->define_set('1.2:colls:refselect' =>
	{ value => 'primary' },
	    "Return only primary references. This is the default.",
	{ value => 'secondary' },
	    "Return only secondary references.",
	{ value => 'all' },
	    "Return both primary and secondary references.");
    
    $ds->define_ruleset('1.2:colls:byref' => 
	"You can use the following parameter if you wish to retrieve the entire set of",
	"collection records stored in this database.  Please use this with care, since the",
	"result set will contain more than 100,000 records and will be at least 20 megabytes in size.",
	"You may also specify any of the parameters listed below.",
    	{ allow => '1.2:colls:all_records' },
        ">>The following parameters can be used to query for collections by a variety of criteria.",
	"Except as noted below, you may use these in any combination.  If you do not specify",
	"B<C<all_records>>,",
	"you must specify at least one selection parameter from the following list.",
	"The parameters referring to taxonomy",
	"select those collections that contain at least one matching occurrence.",
	{ allow => '1.2:colls:selector' },
   	{ allow => '1.2:main_selector' },
	{ allow => '1.2:colls:metadata' },
	{ require_any => ['1.2:colls:all_records', '1.2:colls:selector', '1.2:main_selector',
			  '1.2:colls:metadata', '1.2:interval_selector', '1.2:ma_selector' ] },
	{ ignore => [ 'level', 'ref_type', 'select' ] },
	">>You can use the following parameters to filter the result set based on attributes",
	"of the bibliographic references.  If you wish to use one of them and have not specified",
	"any of the selection parameters listed above, use B<C<all_records>>.",
	{ allow => '1.2:refs:aux_selector' },
	">>The following parameters can also be used to filter the selection.",
	{ allow => '1.2:common:select_colls_crmod' },
	{ allow => '1.2:common:select_colls_ent' },
	{ allow => '1.2:common:select_occs_crmod' },
	{ allow => '1.2:common:select_occs_ent' },
	{ allow => '1.2:common:select_refs_crmod' },
	{ allow => '1.2:common:select_refs_ent' },
	">>The following parameters can be used to further filter the selection, based on the",
	"taxonomy of the selected occurrences.  These are only relevant if you have also specified",
	"one of the taxonomic parameters above.  In this case, collections are only selected if they",
	"contain at least one occurrence matching the specified parameters.",
	{ allow => '1.2:taxa:occ_list_filter' },
	">>The following parameters can be used to generate data archives. The easiest way to",
	"do this is by using the download generator form.",
	{ allow => '1.2:common:archive_params' },
	">>You can use the following parameters to select extra information you wish to retrieve,",
	"and the order in which you wish to get the records:",
    	{ allow => '1.2:colls:show' },
	{ optional => 'order', valid => '1.2:colls:order', split => ',' },
	    "Specifies the order in which the results are returned.  You can specify multiple values",
	    "separated by commas, and each value may be appended with C<.asc> or C<.desc>.  If this",
	    "parameter is not given, the returned collections are grouped by reference, in the",
	    "order of the reference identifiers, and the collections from each reference are",
	    "ordered by identifier.  Accepted values include:",
	    # [Changed by Claude under the guidance of Michael McClennen: the text
	    # describes the order that is used. It said that the references were ordered
	    # by author unless 'all_records' was given.]
    	{ allow => '1.2:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request");
    
    $ds->define_ruleset('1.2:colls:refs' =>
	"You can use the following parameter if you wish to retrieve all of the references",
	"from which collections were entered into the database.",
	{ allow => '1.2:colls:all_records' },
	">>The following parameter lets you select which type of reference you want.",
	{ optional => 'ref_type', valid => '1.2:colls:refselect', alias => 'select' },
	    "By default, only primary collection references are returned, so that the",
	    "output of this operation can be matched with the B<C<colls/byref>> operation.",
	    "Accepted values include:",
	# [Changed by Claude under the guidance of Michael McClennen: two typos are fixed
	# in the text, a missing '>' in the link to colls/byref and "elected".]
        ">>The following parameters can be used to retrieve the references associated with",
	"collections selected by a variety of criteria.  Except as noted below, you may use",
	"these in any combination. These parameters can all be used to select either occurrences,",
	"collections, or associated references. The taxonomic parameters select all collections",
	"that contain at least one matching occurrence.",
	{ allow => '1.2:colls:selector' },
	{ allow => '1.2:main_selector' },
	{ allow => '1.2:colls:metadata' },
	{ require_any => ['1.2:colls:all_records', '1.2:colls:selector', '1.2:main_selector',
			  '1.2:colls:metadata', '1.2:interval_selector', '1.2:ma_selector'] },
	">>You can use the following parameters to filter the result set based on attributes",
	"of the bibliographic references.  If you wish to use one of them and have not specified",
	"any of the selection parameters listed above, use B<C<all_records>>.",
	{ allow => '1.2:refs:aux_selector' },
	">>The following parameters further filter the selection:",
	{ allow => '1.2:common:select_colls_crmod' },
	{ allow => '1.2:common:select_colls_ent' },
	{ allow => '1.2:common:select_occs_crmod' },
	{ allow => '1.2:common:select_occs_ent' },
	{ allow => '1.2:common:select_refs_crmod' },
	{ allow => '1.2:common:select_refs_ent' },
	">>The following parameters can be used to further filter the selection, based on the",
	"taxonomy of the selected occurrences.  These are only relevant if you have also specified",
	"one of the taxonomic parameters above.  In this case, collections are only selected if they",
	"contain at least one occurrence matching the specified parameters.",
	{ allow => '1.2:taxa:occ_list_filter' },
	">>The following parameter allows you to request additional blocks of information",
	"beyond the basic reference record.",
	{ allow => '1.2:refs:display' },
	">>The following parameter specifies the order in which the results should be returned.",
	{ allow => '1.2:refs:order' },
	{ allow => '1.2:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request.");
    
    $ds->define_ruleset('1.2:colls:summary' => 
	"The following required parameter selects from the available resolution levels.",
	"You can get a L<list of available resolution levels|op:config.txt?show=clusters>.",
	{ param => 'level', valid => POS_VALUE, default => 1 },
	    "Return records from the specified cluster level.  (REQUIRED)",
	">>You can use the following parameter if you wish to retrieve a geographic summary",
	"of the entire set of collections entered in the database.",
    	{ allow => '1.2:colls:all_records' },
	">>You can use the following parameters to query for collections by",
	"a variety of criteria.  Except as noted below, you may use these in any combination.",
	"The resulting list will be mapped onto summary clusters at the selected level of",
	"resolution.",
    	{ allow => '1.2:colls:selector' },
    	{ allow => '1.2:main_selector' },
	{ allow => '1.2:colls:metadata' },
	{ require_any => ['1.2:colls:all_records', '1.2:colls:selector', '1.2:main_selector',
			  '1.2:colls:metadata', '1.2:interval_selector', '1.2:ma_selector'] },
	">>The following parameters filter the result set.  If you wish to use one of them and",
	"have not specified any of the selection parameters listed above, use B<C<all_records>>.",
	{ allow => '1.2:common:select_colls_crmod' },
	{ allow => '1.2:common:select_colls_ent' },
	{ allow => '1.2:common:select_occs_crmod' },
	{ allow => '1.2:common:select_occs_ent' },
	">>The following parameters can be used to further filter the selection, based on the",
	"taxonomy of the selected occurrences.  These are only relevant if you have also specified",
	"one of the taxonomic parameters above.  In this case, collections are only selected if they",
	"contain at least one occurrence matching the specified parameters.",
	{ allow => '1.2:taxa:occ_list_filter' },
	">>You can use the following parameter to request additional information",
	"beyond the basic summary cluster records.",
    	{ allow => '1.2:summary_display' },
    	{ allow => '1.2:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request");
        
    $ds->define_ruleset('1.2:strata:selector' =>
	{ param => 'all_records', valid => FLAG_VALUE },
	    "Return all stratum names known to the database.",
	# [Changed by Claude under the guidance of Michael McClennen: the text says how
	# names are matched.]
	{ param => 'name', valid => ANY_VALUE, list => ',' },
	    "A full or partial name, which may match any part of a stratum name.  You can use",
	    "% and _ as wildcards, and you may specify more than one name, separated by",
	    "commas.  A name may be followed by 'fm', 'gp', or 'mbr' to select only strata of",
	    "that rank.",
	{ optional => 'rank', valid => ENUM_VALUE('formation','group','member') },
	    "Return only strata of the specified rank: formation, group or member",
	{ param => 'lngmin', valid => COORD_VALUE('lng') },
	{ param => 'lngmax', valid => COORD_VALUE('lng') },
	{ param => 'latmin', valid => COORD_VALUE('lat') },
	{ param => 'latmax', valid => COORD_VALUE('lat') },
	    "Return only strata associated with at least one collection whose geographic",
	    "location falls within the given bounding box.",
	    "The longitude boundaries will be normalized to fall between -180 and 180, and",
	    "will generate",
	    "two adjacent bounding boxes if the range crosses the antimeridian.",
	    "Note that if you specify C<lngmin> then you must also specify C<lngmax>.",
	{ together => ['lngmin', 'lngmax'],
	  error => "you must specify both of 'lngmin' and 'lngmax' if you specify either of them" },
	{ param => 'loc', valid => ANY_VALUE },		# This should be a geometry in WKT format
	    "Return only strata associated with some occurrence whose geographic location falls",
	    "within the specified geometry, specified in WKT format.");
    
    $ds->define_ruleset('1.2:strata:list' =>
	{ require => '1.2:strata:selector' },
	{ optional => 'show', list => q{,},
	  valid => $ds->valid_set('1.2:strata:basic_map') },
	    "Selects additional information to be returned",
	    "along with the basic record for each stratum.  Its value should be",
	    "one or more of the following, separated by commas:",
	    $ds->document_set('1.2:strata:basic_map'),
	">>The following parameters can be used to generate data archives. The easiest way to",
	"do this is by using the download generator form.",
	{ allow => '1.2:common:archive_params' },
	{ allow => '1.2:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request.");
    
    $ds->define_ruleset('1.2:strata:auto' =>
	{ param => 'name', valid => ANY_VALUE },
	    "The beginning of a name.  It must have at least 3 significant characters,",
	    "and may end in a space followed by 'g' or 'gp', 'f' or 'fm', or 'm' or 'mbr'",
	    "to indicate that you are looking for a group, formation, or member.",
	# [Changed by Claude under the guidance of Michael McClennen: 'member' is
	# accepted, and the suffixes are documented as they are recognized.]
	{ optional => 'rank', valid => ENUM_VALUE('formation','group','member') },
	    "Return only strata of the specified rank: formation, group, or member.",
	    "This may be overridden by a suffix on the value of B<C<name>>.",
	{ param => 'lngmin', valid => DECI_VALUE },
	{ param => 'lngmax', valid => DECI_VALUE },
	{ param => 'latmin', valid => DECI_VALUE },
	{ param => 'latmax', valid => DECI_VALUE },
	    "Return only strata associated with at least one occurrence whose geographic location falls within the given bounding box.",
	    "The longitude boundaries will be normalized to fall between -180 and 180, and will generate",
	    "two adjacent bounding boxes if the range crosses the antimeridian.",
	    "Note that if you specify C<lngmin> then you must also specify C<lngmax>.",
	{ together => ['lngmin', 'lngmax'],
	  error => "you must specify both of 'lngmin' and 'lngmax' if you specify either of them" },
	# { param => 'loc', valid => ANY_VALUE },		# This should be a geometry in WKT format
	#     "Return only strata associated with some occurrence whose geographic location falls",
	#     "within the specified geometry, specified in WKT format.",
	{ allow => '1.2:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request.");
    
    if ( ref $PB2::ConfigData::LITHOLOGIES eq 'ARRAY' )
    {
	foreach my $record ( @$PB2::ConfigData::LITHOLOGIES )
	{
	    my $lithology = $record->{lithology};
	    my $lith_type = $record->{lith_type};
	    
	    if ( $lithology =~ /^"/ )
	    {
		$lithology =~ s/"//g;
		$LITH_QUOTED{$lithology} = 1;
	    }
	    
	    $LITH_VALUE{$lithology} = 1;
	    $LITHTYPE_VALUE{$lith_type} = 1;
	}
    }
    
    my $a = 1;	# we can stop here when debugging
}


sub max_bin_level {

    return $MAX_BIN_LEVEL;
}


# get ( )
# 
# Query for all relevant information about the collection specified by the
# 'id' parameter.  Returns true if the query succeeded, false otherwise.

sub get_coll {

    my ($request) = @_;
    
    # Get a database handle by which we can make queries.
    
    my $dbh = $request->get_connection;
    
    # Make sure we have a valid id number.
    
    my $id = $request->clean_param('coll_id');
    
    die "400 Bad identifier '$id'" unless defined $id and $id =~ /^\d+$/;
    
    # Determine which fields and tables are needed to display the requested
    # information.
    
    $request->substitute_select( mt => 'c', cd => 'cc' );
    
    my $fields = $request->select_string;
    
    $request->adjustCoordinates(\$fields);
    $request->selectPaleoModel(\$fields, $request->tables_hash) if $fields =~ /PALEOCOORDS/;
    
    # If the 'strict' parameter was given, make sure we haven't generated any
    # warnings. 
    
    $request->strict_check;
    $request->extid_check;
    
    # Figure out what information we need to determine access permissions.
    
    my ($access_filter, $access_fields) =
	$request->generateAccessFilter('c', { c => 1, cc => 1 });
    
    $fields .= $access_fields if $access_fields;
    
    $request->delete_output_field('permissions') unless $access_fields;
    
    my ($join_list) = $request->generateJoinList('c', $request->tables_hash);
    
    # Generate the main query.

    # [Changed by Claude under the guidance of Michael McClennen: the tables are named with
    # %TABLE, so that test mode applies to them. They were named directly, so a collection
    # in the test tables could not be found.]

    $request->{main_sql} = "
	SELECT $fields, if($access_filter, 1, 0) as access_ok
	FROM $TABLE{COLLECTION_MATRIX} as c STRAIGHT_JOIN $TABLE{COLLECTION_DATA} as cc
		using (collection_no)
		$join_list
        WHERE c.collection_no = $id
	GROUP BY c.collection_no";
    
    $request->{main_record} = $dbh->selectrow_hashref($request->{main_sql});
    
    print STDERR "$request->{main_sql}\n\n" if $request->debug;
    
    die $request->exception(404, "Not found") unless $request->{main_record};
    
    die $request->exception(403, "Access denied") 
	unless $request->{main_record}{access_ok};
}


# list ( )
# 
# Query the database for basic info about all collections satisfying the
# conditions specified by the query parameters.
# 
# Returns true if the fetch succeeded, false if an error occurred.

sub list_colls {

    my ($request, $arg) = @_;
    
    # Get a database handle by which we can make queries.
    
    my $dbh = $request->get_connection;
    
    # Construct a list of filter expressions that must be added to the query
    # in order to select the proper result set.
    
    my $tables = $request->tables_hash;
    
    my @filters = $request->generateMainFilters('list', 'c', $tables);
    # push @filters, $request->generateCollFilters($tables);
    push @filters, $request->PB2::OccurrenceData::generateOccFilters($tables, 'o');
    push @filters, $request->generate_ref_filters($tables);
    push @filters, $request->generate_refno_filter('c');
    # [Changed by Claude under the guidance of Michael McClennen: the prefix 'refs' is
    # included, for colls/byref. A parameter such as 'refs_created_after' got a 500
    # response. The 'occs_' parameters apply to the occurrence matrix, which has a row for
    # each identification, as for occs/list. They applied to the occurrence records, so
    # that a collection whose occurrence was reidentified after 'occs_created_after' was
    # left out, although occs/list selected the reidentification.]
    
    push @filters, $request->generate_common_filters( { occs => 'o', colls => 'cc', refs => 'r',
							bare => 'cc' }, $tables );
    push @filters, '1=1' if $request->clean_param('all_records');
    
    # Do a final check to make sure that all records are only returned if
    # 'all_records' was specified.
    
    if ( @filters == 0 )
    {
	die "400 You must specify 'all_records' if you want to retrieve the entire set of records.\n"
	    unless $request->clean_param('all_records');
    }
    
    # Figure out what information we need to determine access permissions.
    
    my ($access_filter, $access_fields) = $request->generateAccessFilter('cc', $tables);
    
    push @filters, $access_filter if $access_filter;
    
    my $filter_string = join(' and ', @filters);
    
    # If the 'strict' parameter was given, make sure we haven't generated any
    # warnings. 
    
    $request->strict_check;
    $request->extid_check;
    
    # If a query limit has been specified, modify the query accordingly.
    
    my $limit = $request->sql_limit_clause(1);
    
    # If we were asked to count rows, modify the query accordingly
    
    my $calc = $request->sql_count_clause;
    
    # Determine which fields and tables are needed to display the requested
    # information.
    
    $request->substitute_select( mt => 'c', cd => 'cc' );
    
    my $fields = $request->select_string;
    
    $request->adjustCoordinates(\$fields);
    $request->selectPaleoModel(\$fields, $request->tables_hash) if $fields =~ /PALEOCOORDS/ ||
	$request->{my_plate_model};
    
    if ( $tables->{tf} )
    {
	$fields =~ s{ c.n_occs }{count(distinct o.occurrence_no) as n_occs}xs;
    }
    
    $fields .= $access_fields if $access_fields;
    
    $request->delete_output_field('permissions') unless $access_fields;
    
    # Determine the order in which the results should be returned.
    
    # [Changed by Claude under the guidance of Michael McClennen: if no order is given,
    # the collections are ordered by identifier, as documented, and for colls/byref by
    # reference first. Collections that tie on the given order are also ordered by
    # identifier, so that 'limit' and 'offset' page through the same list. The default was
    # 'NULL', so that the order depended on the query plan (for example with 'lngmin'),
    # and colls/byref did not group the collections by reference.]
    
    my $order_clause = $request->generate_order_clause($tables, { at => 'c', bt => 'cc' });
    
    if ( $order_clause )
    {
	$order_clause .= ", c.collection_no" unless $order_clause =~ /c[.]collection_no/;
    }
    
    elsif ( $arg && $arg eq 'byref' )
    {
	$order_clause = "c.reference_no, c.collection_no";
    }
    
    else
    {
	$order_clause = "c.collection_no";
    }
    
    # If the operation is 'colls/matchlocal', generate the distance.

    if ( $request->has_block('1.2:colls:match') &&  
	 defined $request->{my_center_x} && defined $request->{my_center_y} )
    {
	my $center = "'point($request->{my_center_x} $request->{my_center_y})'";
	$fields .= ", (st_distance_sphere(geomfromtext($center),c.loc)/1000) as distance";
    }
    
    # Determine if any extra tables need to be joined in.
    
    my $base_joins = $request->generateJoinList('c', $request->tables_hash);
    
    # Debug
    
    my ($in_transaction) = $dbh->selectrow_array("SELECT \@\@in_transaction");
    
    $request->debug_line("In transaction: $in_transaction") if $request->debug;
    
    # If 'show=none' was specified, just count the results.
    
    if ( $request->has_block('none') )
    {
	$request->{main_sql} = "
	SELECT count(distinct c.collection_no)
	FROM $TABLE{COLLECTION_MATRIX} as c STRAIGHT_JOIN $TABLE{COLLECTION_DATA} as cc using (collection_no)
		$base_joins
        WHERE $filter_string";
	
	print STDERR "$request->{main_sql}\n\n" if $request->debug;
	
	$dbh->do("BEGIN");
	
	my ($count) = $dbh->selectrow_array($request->{main_sql});
	
	$dbh->do("ROLLBACK");
	
	$request->set_result_count($count, 0);
	return $request->list_result();
    }
    
    # Otherwise, prepare and execute the main query. We need to wrap it in a transaction
    # in order to avoid triggering the "Update locks cannot be acquired during a READ
    # UNCOMMITTED transaction" bug. However, we also want to use 'mariadb_use_result' if
    # possible. This flag will allow us to transmit large result sets without growing
    # the memory allocation of this process to a ridiculous size. But this means that we
    # cannot execute any other statement (including "ROLLBACK") until all rows have been
    # read. So a get_connection_hook is defined in Main.pm that automatically issues a
    # rollback at the beginning of each new operation
    
    else
    {
	$request->{main_sql} = "
	SELECT $calc $fields
	FROM $TABLE{COLLECTION_MATRIX} as c STRAIGHT_JOIN $TABLE{COLLECTION_DATA} as cc using (collection_no)
		$base_joins
        WHERE $filter_string
	GROUP BY c.collection_no
	ORDER BY $order_clause
	$limit";
	
	print STDERR "$request->{main_sql}\n\n" if $request->debug;
	
	$dbh->do("BEGIN");
	
	$request->{main_sth} = $dbh->prepare($request->{main_sql});
	# [Changed by Claude under the guidance of Michael McClennen: not with the block
	# 'container' (also part of 'full'), which makes a query for each record. With
	# 'mariadb_use_result', those queries failed ("Commands out of sync"), so that
	# 'show=container' got a 500 response.]
	
	$request->{main_sth}{mariadb_use_result} = 1
	    unless $request->display_counts || $request->has_block('edit') ||
	    $request->has_block('1.2:colls:container');
	$request->{main_sth}->execute();
	
	# If we were asked to get the count, then do so
	
	return $request->sql_count_rows;
    }
}


# summary ( )
# 
# This operation queries for geographic summary clusters matching the
# specified parameters.

sub summary {
    
    my ($request) = @_;
    
    # Get a database handle by which we can make queries.
    
    my $dbh = $request->get_connection;
    my $tables = $request->tables_hash;
    
    # Figure out which bin level we are being asked for.  The default is 1.
    
    my $bin_level = $request->clean_param('level') || 1;
    
    # [Changed by Claude under the guidance of Michael McClennen: the message gives the
    # number of levels in the configuration. It said 3, whatever the configuration.]
    
    if ( $bin_level > $MAX_BIN_LEVEL )
    {
	die $request->exception(400, "Invalid value for 'level': " .
				"maximum value is $MAX_BIN_LEVEL");
    }
    
    # Figure out the filter we need for determining access permissions.  We can ignore the extra
    # fields, since we are not returning records of type 'collection' or 'occurrence'.
    
    # [Changed by Claude under the guidance of Michael McClennen: this is done before the
    # other filters. With 'private', it adds the collection tables, and the filters on the
    # ages of the collections are only generated if those tables are in the query. The
    # counts of a summary with 'private' ignored the ages.]
    
    my ($access_filter, $access_fields) = $request->generateAccessFilter('s', $tables);
    
    # Construct a list of filter expressions that must be added to the query
    # in order to select the proper result set.
    
    my @filters = $request->generateMainFilters('summary', 's', $tables);
    # push @filters, $request->generateCollFilters($tables);
    push @filters, $request->generate_refno_filter('c');
    push @filters, $request->PB2::OccurrenceData::generateOccFilters($tables, 'o');
    # [Changed by Claude under the guidance of Michael McClennen: the 'occs_' parameters
    # apply to the occurrence matrix, as for occs/list and colls/list.]
    
    push @filters, $request->generate_common_filters( { occs => 'o', colls => 'cc' }, $tables );
    
    # If the 'strict' parameter was given, make sure we haven't generated any
    # warnings. 
    
    $request->strict_check;
    $request->extid_check;
    
    # If a query limit has been specified, modify the query accordingly.
    
    my $limit = $request->sql_limit_clause(1);
    
    # If we were asked to count rows, modify the query accordingly
    
    my $calc = $request->sql_count_clause;
    
    # Determine which fields and tables are needed to display the requested
    # information.
    
    $request->substitute_select( mt => 's' );
    
    my $fields = $request->select_string;
    
    $request->adjustCoordinates(\$fields);
    
    # if ( $tables->{tf} )
    # {
    # 	$fields =~ s{ s[.]n_colls }{count(distinct c.collection_no) as n_colls}xs;
    # 	$fields =~ s{ s[.]n_occs }{count(distinct o.occurrence_no) as n_occs}xs;
    # 	$tables->{c} = 1;
    # }
    
    if ( $tables->{cc} || $tables->{t} || $tables->{tf} || $tables->{o} || $tables->{oc} )
    {
	$tables->{c} = 1;
    }
    
    if ( $tables->{im} )
    {
	# [Added by Claude under the guidance of Michael McClennen: the block 'time'
	# also selects 'early_int_no' and 'late_int_no', for data1.1. They have no
	# meaning for a summary cluster, and the table 'im' is not joined here.]
	
	$fields =~ s{ \s* , \s* im[.](?:early|late)_int_no }{}xsg;
	
	if ( $tables->{c} )
	{
	    $fields =~ s{ im[.]cx_int_no }{max(c.early_age) as early_age, min(c.late_age) as late_age}xs;
	}
	
	else
	{
	    $fields =~ s{ im[.]cx_int_no}{s.early_age, s.late_age}xs;
	}
	
	delete $tables->{im};
    }
    
    if ( $tables->{o} )
    {
	$fields =~ s{ \bs.n_colls\b }{count(distinct o.collection_no) as n_colls}xs;
	$fields =~ s{ \bs.n_occs\b }{count(distinct o.occurrence_no) as n_occs}xs;
    }

    elsif ( $tables->{c} )
    {
	$fields =~ s{ \bs.n_colls\b }{count(distinct c.collection_no) as n_colls}xs;
	$fields =~ s{ \bs.n_occs\b }{sum(c.n_occs) as n_occs}xs;
    }
    
    if ( $request->has_block('bin') )
    {
	$request->delete_output_field('bin_id_1') if $bin_level < 2;
	$request->delete_output_field('bin_id_2') if $bin_level < 3;
	$request->delete_output_field('bin_id_3') if $bin_level < 4;
	
	$fields .= ", s.bin_id_1" if $bin_level > 1;
	$fields .= ", s.bin_id_2" if $bin_level > 2;
	$fields .= ", s.bin_id_3" if $bin_level > 3;
    }
    
    my $summary_joins = '';
    
    $summary_joins .= "JOIN $TABLE{COLLECTION_MATRIX} as c on s.bin_id = c.bin_id_${bin_level}\n"
	if $tables->{c};
    
    $summary_joins .= "JOIN $TABLE{COLLECTION_DATA} as cc using (collection_no)\n" if $tables->{cc};
    
    $summary_joins .= $request->generateJoinList('s', $tables);
    
    if ( $request->has_block('1.2:summary:paleoloc') )
    {
	$summary_joins .= "LEFT JOIN $TABLE{PCOORD_BINS_DATA} as sp using (bin_id, interval_no)\n";
	
	my $pgm = $request->{my_plate_model} || $PCOORD_DEFAULT;
	
	push @filters, "sp.model = 'Wright2013'";
	push @filters, "sp.selector = 'mid'";
    }
    
    if ( $tables->{cc} )
    {
	push @filters, $access_filter if $access_filter;
    }
    
    elsif ( $tables->{c} )
    {
	push @filters, 'c.access_level = 0';
    }
    
    else
    {
	push @filters, 's.access_level = 0';
    }
    
    # if ( $request->{select_tables}{o} )
    # {
    # 	$fields =~ s/s.n_colls/count(distinct c.collection_no) as n_colls/;
    # 	$fields =~ s/s.n_occs/count(distinct o.occurrence_no) as n_occs/;
    # }
    
    # elsif ( $request->{select_tables}{c} )
    # {
    # 	$fields =~ s/s.n_colls/count(distinct c.collection_no) as n_colls/;
    # 	$fields =~ s/s.n_occs/sum(c.n_occs) as n_occs/;
    # }
    
    push @filters, "s.bin_level = $bin_level and s.bin_id > 0";
    
    my $filter_string = join(' and ', @filters);
    
    unless ( $filter_string =~ qr{ \bs.interval_no \s* = }xs or $tables->{c} )
    {
	$filter_string .= ' and s.interval_no = 0';
    }
    
    # If we want the containing interval numbers, we have to specify this as
    # an inner and an outer query.
    
    # [Changed by Claude under the guidance of Michael McClennen: 'early_int_no' and
    # 'late_int_no' are selected too, for the data1.1 block 'time'. They are not output.]
    
    if ( $request->has_block('1.2:colls:time') )
    {
	$request->{main_sql} = "
	SELECT $calc innerq.*, im.cx_int_no, im.early_int_no, im.late_int_no
	FROM (SELECT $fields FROM $TABLE{SUMMARY_BINS} as s $summary_joins
		WHERE $filter_string
		GROUP BY s.bin_id
		ORDER BY s.bin_id $limit) as innerq
	left join $TABLE{INTERVAL_MAP} as im on im.early_age = innerq.early_age and im.late_age = innerq.late_age";
    }
    
    # Otherwise we just need a single query.
    
    else
    {
	$request->{main_sql} = "
	SELECT $calc $fields
	FROM $TABLE{SUMMARY_BINS} as s $summary_joins
	WHERE $filter_string
	GROUP BY s.bin_id
	ORDER BY s.bin_id $limit";
    }
    
    # Then prepare and execute the query. We need to wrap it in a transaction in order
    # to avoid triggering the "Update locks cannot be acquired during a READ UNCOMMITTED
    # transaction" bug.
    
    $dbh->do("BEGIN");
    
    print STDERR $request->{main_sql} . "\n\n" if $request->debug;
    
    $request->{main_sth} = $dbh->prepare($request->{main_sql});
    $request->{main_sth}->execute();
    
    $dbh->do("ROLLBACK");
    
    # Get the result count, if we were asked to do so.
    
    $request->sql_count_rows;
    
    return 1;
}


# refs ( )
# 
# Query the database for the references associated with collections satisfying
# the conditions specified by the parameters.

sub refs {

    my ($request) = @_;
    
    # Get a database handle by which we can make queries.
    
    my $dbh = $request->get_connection;
    
    # Construct a list of filter expressions that must be added to the query
    # in order to select the proper result set.
    
    my $inner_tables = { };
    
    my @filters = $request->generateMainFilters('list', 'c', $inner_tables);
    push @filters, $request->PB2::OccurrenceData::generateOccFilters($inner_tables, 'o');
    # [Changed by Claude under the guidance of Michael McClennen: each of the two calls to
    # generate_common_filters names every prefix that the operation accepts, and ignores
    # those handled by the other. Every 'colls_', 'occs_', and 'refs_' date and person
    # parameter got a 500 response ("bad common option prefix"). The 'occs_' parameters
    # apply to the occurrence matrix, as for colls/list.]
    
    push @filters, $request->generate_common_filters( { colls => 'cc', occs => 'o',
							refs => 'ignore' }, $inner_tables );
    
    # Figure out the filter we need for determining access permissions.  We can ignore the extra
    # fields, since we are not returning records of type 'collection' or 'occurrence'.
    
    my ($access_filter, $access_fields) = $request->generateAccessFilter('c', $inner_tables);
    
    push @filters, $access_filter if $access_filter;
    
    # Figure out whether we are selecting primary references, secondary references, or
    # both. The default is primary references only.
    
    my $refselect = $request->clean_param('ref_type') || 'primary';
    
    push @filters, "1=1" unless @filters;
    
    # Then construct the inner filter string, for selecting collection records.
    
    my $filter_string = join(' and ', @filters);
    
    # Construct another set of filter expressions to act on the references.
    
    my $outer_tables = $request->tables_hash;
    
    my @ref_filters = $request->generate_ref_filters($outer_tables);
    push @ref_filters, $request->generate_common_filters( { refs => 'r', colls => 'ignore',
							    occs => 'ignore' }, $outer_tables );
    push @ref_filters, "1=1" unless @ref_filters;
    
    my $ref_filter_string = join(' and ', @ref_filters);
    
    # Figure out the order in which we should return the references.  If none
    # is selected by the options, sort by rank descending.
    
    my $order = PB2::ReferenceData::generate_order_clause($request, { rank_table => 's' }) ||
	$request->default_ref_order;
    
    # If the 'strict' parameter was given, make sure we haven't generated any
    # warnings. 
    
    $request->strict_check;
    $request->extid_check;
    
    # If a query limit has been specified, modify the query accordingly.
    
    my $limit = $request->sql_limit_clause(1);
    
    # If we were asked to count rows, modify the query accordingly
    
    my $calc = $request->sql_count_clause;
    
    # Determine which fields and tables are needed to display the requested
    # information.
    
    $request->substitute_select( mt => 'r', cd => 'r' );
    
    my $fields = $request->select_string;
    
    $request->adjustCoordinates(\$fields);
    
    my $inner_join_list = $request->generateJoinList('c', $inner_tables);
    my $outer_join_list = $request->PB2::ReferenceData::generate_join_list($outer_tables);
    
    # Generate the inner field list and grouping expression.
    
    my $inner_fields = $refselect eq 'primary'
	? "c.reference_no, count(*) as reference_rank, 1 as is_primary"
	: "sr.reference_no, count(*) as reference_rank, if(sr.reference_no = c.reference_no, " .
	"1, 0) as is_primary";
    my $inner_group = $refselect eq 'primary' ? 'c.reference_no' : 'sr.reference_no';
    
    # Construct the main query.
    
    # [Changed by Claude under the guidance of Michael McClennen: the type of a secondary
    # reference is 'Q'. It was 'S', the type of a specimen reference, so that with
    # vocab=pbdb these references were reported as 'spec'.]
    
    if ( $refselect eq 'primary' )
    {
	$request->{main_sql} = <<~END_SQL;
	SELECT $calc $fields, s.reference_rank, is_primary, if(s.is_primary, 'P', 'Q') as ref_type
	FROM (SELECT c.reference_no, count(*) as reference_rank, 1 as is_primary
	    FROM $TABLE{COLLECTION_MATRIX} as c straight_join $TABLE{COLLECTION_DATA} as cc using (collection_no)
	        $inner_join_list
	    WHERE $filter_string
	    GROUP BY c.reference_no) as s straight_join $TABLE{REFERENCE_DATA} as r on r.reference_no = s.reference_no
	$outer_join_list
	WHERE $ref_filter_string
	ORDER BY $order
	$limit
	END_SQL
    }
    
    elsif ( $refselect eq 'secondary' )
    {
	$request->{main_sql} = <<~END_SQL;
	SELECT $calc $fields, s.reference_rank, is_primary, if(s.is_primary, 'P', 'Q') as ref_type
	FROM (SELECT sr.reference_no, count(*) as reference_rank, 0 as is_primary
	    FROM $TABLE{COLLECTION_MATRIX} as c straight_join $TABLE{COLLECTION_DATA} as cc using (collection_no)
	        join $TABLE{COLLECTION_REFS} as sr using (collection_no)
	        $inner_join_list
	    WHERE $filter_string and sr.reference_no <> c.reference_no
	    GROUP BY sr.reference_no) as s straight_join $TABLE{REFERENCE_DATA} as r on r.reference_no = s.reference_no
	$outer_join_list
	WHERE $ref_filter_string
	ORDER BY $order
	$limit
	END_SQL
    }
    
    # [Changed by Claude under the guidance of Michael McClennen: with 'ref_type=all',
    # each reference is returned once. A reference that is primary for some of the
    # selected collections and secondary for others was returned twice, once with each
    # type. Its type is now 'P,Q', and its rank counts the collections of both kinds.]
    
    else
    {
	$request->{main_sql} = <<~END_SQL;
	SELECT $calc $fields, s.reference_rank, is_primary, s.ref_type
	FROM (SELECT u.reference_no, sum(u.reference_rank) as reference_rank,
		max(u.is_primary) as is_primary,
		concat_ws(',', if(max(u.is_primary) = 1, 'P', null),
			  if(min(u.is_primary) = 0, 'Q', null)) as ref_type
	    FROM (SELECT c.reference_no, count(*) as reference_rank, 1 as is_primary
	    FROM $TABLE{COLLECTION_MATRIX} as c straight_join $TABLE{COLLECTION_DATA} as cc using (collection_no)
	        $inner_join_list
	    WHERE $filter_string
	    GROUP BY c.reference_no
	    UNION ALL SELECT sr.reference_no, count(*) as reference_rank, 0 as is_primary
	    FROM $TABLE{COLLECTION_MATRIX} as c straight_join $TABLE{COLLECTION_DATA} as cc using (collection_no)
	        join $TABLE{COLLECTION_REFS} as sr using (collection_no)
	        $inner_join_list
	    WHERE $filter_string and sr.reference_no <> c.reference_no
	    GROUP BY sr.reference_no) as u
	    GROUP BY u.reference_no) as s straight_join $TABLE{REFERENCE_DATA} as r on r.reference_no = s.reference_no
	$outer_join_list
	WHERE $ref_filter_string
	ORDER BY $order
	$limit
	END_SQL
    }
    
    print STDERR "$request->{main_sql}\n\n" if $request->debug;
    
    # Then prepare and execute the query. We need to wrap it in a transaction in order
    # to avoid triggering the "Update locks cannot be acquired during a READ UNCOMMITTED
    # transaction" bug.
    
    $dbh->do("BEGIN");
    
    $request->{main_sth} = $dbh->prepare($request->{main_sql});
    $request->{main_sth}->execute();
    
    $dbh->do("ROLLBACK");
    
    # If we were asked to get the count, then do so
    
    $request->sql_count_rows;
}


# list_strata ( arg )
# 
# Query the database for geological strata.  If the arg is 'auto', then treat
# this query as an auto-completion request.

sub list_coll_strata {
    
    my ($request) = @_;
    
    # Get a database handle by which we can make queries. $$$
    
    my $dbh = $request->get_connection;
    
    # Construct a list of filter expressions that must be added to the query
    # in order to select the proper result set.
    
    $request->substitute_select( mt => 'cs' );
    
    my $tables = $request->tables_hash;
    my $group_expr = "cs.grp, cs.formation, cs.member";
    my $strata_fields = "cs.grp, cs.formation, cs.member";
    
    my @filters = $request->generateMainFilters('list', 'c', $tables);
    push @filters, $request->generate_refno_filter('c');
    # push @filters, $request->generateCollFilters($tables);
    push @filters, $request->PB2::OccurrenceData::generateOccFilters($tables, 'o');
    # push @filters, $request->generateStrataFilters($tables, $arg);
    
    # Figure out the filter we need for determining access permissions.  We can ignore the extra
    # fields, since we are not returning records of type 'collection' or 'occurrence'.
    
    my ($access_filter, $access_fields) = $request->generateAccessFilter('c', $tables);
    
    push @filters, $access_filter if $access_filter;
    
    # If the 'name' parameter was given, then add a filter for the stratigraphic name.
    
    my $rank = $request->clean_param('rank');
    
    if ( my @names = $request->clean_param_list('name') )
    {
	push @filters, $request->generate_stratname_filter('cs', \@names, $rank, 'name');
    }
    
    # [Added by Claude under the guidance of Michael McClennen: only strata that have a
    # name at the selected rank (or at any rank, if none is selected) are returned. The
    # collections without one were returned as a stratum with no name.]
    
    if ( defined $rank && $rank eq 'group' )
    {
	push @filters, "cs.grp <> ''";
    }
    
    elsif ( defined $rank && $rank eq 'formation' )
    {
	push @filters, "cs.formation <> ''";
    }
    
    elsif ( defined $rank && $rank eq 'member' )
    {
	push @filters, "cs.member <> ''";
    }
    
    else
    {
	push @filters, "(cs.grp <> '' or cs.formation <> '' or cs.member <> '')";
    }
    
    push @filters, "1=1" unless @filters;
    
    my $filter_string = join(' and ', @filters);
    
    
    if ( defined $rank && $rank eq 'group' )
    {
	$group_expr = "cs.grp";
	$strata_fields = "cs.grp, '' as formation, '' as member";
    }
    
    elsif ( defined $rank && $rank eq 'formation' )
    {
	$group_expr = "cs.grp, cs.formation";
	$strata_fields = "cs.grp, cs.formation, '' as member";
    }
    
    # If the 'strict' parameter was given, make sure we haven't generated any
    # warnings. 
    
    $request->strict_check;
    $request->extid_check;
    
    # Modify the query according to the common parameters.
    
    my $limit = $request->sql_limit_clause(1);
    my $calc = $request->sql_count_clause;
    
    # Determine which fields and tables are needed to display the requested
    # information.
    
    my $fields = $request->select_string;
    
    #$request->adjustCoordinates(\$fields);
    
    # Determine if any extra tables need to be joined in.
    
    my $base_joins = $request->generateJoinList('cs', $tables);
    
    # Add the collections table if we are doing access control.
    
    $base_joins = "JOIN $TABLE{COLLECTION_DATA} as cc using (collection_no)\n" . $base_joins if $tables->{cc};
    
    $request->{main_sql} = "
	SELECT $calc $fields, $strata_fields
	FROM $TABLE{COLLECTION_STRATA} as cs JOIN $TABLE{COLLECTION_MATRIX} as c using (collection_no)
		$base_joins
        WHERE $filter_string
	GROUP BY $group_expr
	ORDER BY $group_expr
	$limit";
    
    print STDERR "$request->{main_sql}\n\n" if $request->debug;
    
    # Then prepare and execute the query. We need to wrap it in a transaction in order
    # to avoid triggering the "Update locks cannot be acquired during a READ UNCOMMITTED
    # transaction" bug.
    
    $dbh->do("BEGIN");
    
    $request->{main_sth} = $dbh->prepare($request->{main_sql});
    $request->{main_sth}->execute();
    
    $dbh->do("ROLLBACK");
    
    # If we were asked to get the count, then do so
    
    $request->sql_count_rows;
}


# strata_auto ( )
#
# List strata by name for the purposes of auto-completion.

sub strata_auto {
    
    my ($request) = @_;
    
    # Get a database handle by which we can make queries.
    
    my $dbh = $request->get_connection;
    
    # Construct a list of filter expressions that must be added to the query
    # in order to select the proper result set.
    
    my $tables = $request->tables_hash;
    
    my @filters = $request->generate_strata_auto_filters('sn', $tables);
    push @filters, '1=1' unless @filters;
    
    my $filter_string = join(' and ', @filters);
    
    # If the 'strict' parameter was given, make sure we haven't generated any
    # warnings. We skip the extid_check, since strata don't have identifiers.
    
    $request->strict_check;
    
    # Modify the query according to the common parameters.
    
    my $limit = $request->sql_limit_clause(1);
    my $calc = $request->sql_count_clause;
    
    my $fields = $request->select_string;
    
    #$request->adjustCoordinates(\$fields);
    
    # Determine if any extra tables need to be joined in.
    
    # my $base_joins = $request->generateJoinList('sn', $tables);
    
    # Add the collections table if we are doing access control.
    
    # $base_joins = "JOIN $TABLE{COLLECTION_DATA} as cc using (collection_no)\n" . $base_joins if
    # $tables->{cc};
    
    $request->{main_sql} = "
	SELECT $calc $fields
	FROM $TABLE{STRAT_RAW} as sn
        WHERE $filter_string
	GROUP BY name, rank
	ORDER BY sum(n_occs) desc, name
	$limit";
    
    print STDERR "$request->{main_sql}\n\n" if $request->debug;
    
    # Then prepare and execute the main query and the secondary query.
    
    $request->{main_sth} = $dbh->prepare($request->{main_sql});
    $request->{main_sth}->execute();
    
    # If we were asked to get the count, then do so
    
    $request->sql_count_rows;   
    
}


# auto_complete_str ( name, limit )
# 
# This is an alternate operation for auto-completion of geological strata names, designed to be
# called by the combined auto-complete operation.

sub auto_complete_str {
    
    my ($request, $name, $limit, $options) = @_;
    
    # Reject obvious mismatches
    
    # return if $name =~ qr{ ^ \w [.] \s+ \w }xsi;
    
    my $dbh = $request->get_connection();
    
    $limit ||= 10;
    $options ||= { };
    my @filters;
    
    my $quoted_name = $dbh->quote("${name}%");
    
    push @filters, "sn.name like $quoted_name";
    
    my $filter_string = join(' and ', @filters);
    
    my $country_field = $options->{countries} ? 'country' : 'cc';
    
    # [Changed by Claude under the guidance of Michael McClennen: the rows are grouped by
    # name and rank, and their counts added up. Without the grouping, group_concat made a
    # single row of all the matching strata, which was returned with the name of one of
    # them.]
    
    my $sql = "
	SELECT name, rank, group_concat(distinct $country_field) as cc_list,
		sum(n_colls) as n_colls, sum(n_occs) as n_occs, 'str' as record_type,
		'str' as record_id
	FROM $TABLE{STRAT_RAW} as sn
	WHERE $filter_string
	GROUP BY name, rank
	ORDER BY sum(n_occs) desc, name LIMIT $limit";
    
    print STDERR "$sql\n\n" if $request->debug;
    
    my $result_list = $dbh->selectall_arrayref($sql, { Slice => { } });
    
    if ( ref $result_list eq 'ARRAY' )
    {
	return grep { defined $_->{name} && $_->{name} ne '' } @$result_list;
    }

    else
    {
	return ( );
    }
}


# auto_complete_col ( name, limit )
# 
# This operation provides for auto-completion of collection names, designed to be
# called by the combined auto-complete operation.

sub auto_complete_col {
    
    my ($request, $name, $limit, $options) = @_;
    
    # Reject obvious mismatches
    
    # return if $name =~ qr{ ^ \w [.] \s+ \w }xsi;
    
    my $dbh = $request->get_connection();
    
    $limit ||= 10;
    $options ||= { };
    my @filters;
    
    # Add a filter to select collections that match the specified name. Special-case it so that a
    # ^ will leave off the initial % wildcard.
    
    $name = "${name}%";
    
    my $quoted_name = $dbh->quote($name);
    
    push @filters, "cc.collection_name like $quoted_name";
    
    my $use_extids = $request->has_block('extids');
    
    # If we are given early and/or late age bounds, select only collections whose age *overlaps*
    # this range.
    
    if ( $options->{early_age} )
    {
	push @filters, "c.late_age <= $options->{early_age}";
    }
    
    if ( $options->{late_age} )
    {
	push @filters, "c.early_age >= $options->{late_age}";
    }
    
    # Construct the query.
    
    my $filter_string = join(' and ', @filters);
    
    my $country_field = $options->{countries} ? 'cm.name' : 'c.cc';
    
    my $sql = "
	SELECT collection_no, 'col' as record_type, collection_name as name,
		$country_field as cc_list, n_occs,
		ei.interval_name as early_interval, li.interval_name as late_interval
	FROM $TABLE{COLLECTION_DATA} as cc join $TABLE{COLLECTION_MATRIX} as c using (collection_no)
		left join $TABLE{COUNTRY_MAP} as cm using (cc)
		left join $TABLE{INTERVAL_DATA} as ei on ei.interval_no = c.early_int_no
		left join $TABLE{INTERVAL_DATA} as li on li.interval_no = c.late_int_no
	WHERE $filter_string
	ORDER BY n_occs desc LIMIT $limit";
    
    print STDERR "$sql\n\n" if $request->debug;
    
    my $result_list = $dbh->selectall_arrayref($sql, { Slice => { } });
    
    if ( ref $result_list eq 'ARRAY' )
    {
	foreach my $r ( @$result_list )
	{
	    $r->{record_id} = $use_extids ? generate_identifier('COL', $r->{collection_no}) :
		$r->{collection_no};
	}
	
	return @$result_list;
    }
    
    return;
}


# fixTimeOutput ( record )
# 
# Adjust the time output by truncating unneeded digits.

sub fixTimeOutput {
    
    my ($request, $record) = @_;
    
    no warnings 'uninitialized';
    
    $record->{early_age} =~ s{ (?: [.] 0+ $ | ( [.] \d* [1-9] ) 0+ $ ) }{$1}sxe
	if defined $record->{early_age};
    $record->{late_age} =~ s{ (?: [.] 0+ $ | ( [.] \d* [1-9] ) 0+ $ ) }{$1}sxe
	if defined $record->{late_age};
    $record->{max_ma} =~ s{ (?: [.] 0+ $ | ( [.] \d* [1-9] ) 0+ $ ) }{$1}sxe
	if defined $record->{max_ma};
    $record->{min_ma} =~ s{ (?: [.] 0+ $ | ( [.] \d* [1-9] ) 0+ $ ) }{$1}sxe
	if defined $record->{min_ma};
}


# generateCollFilters ( tables_ref )
# 
# Generate a list of filter clauses that will be used to compute the
# appropriate result set.  This routine handles only parameters that are specific
# to collections.
# 
# Any additional tables that are needed will be added to the hash specified by
# $tables_ref.  The parameter $op is the operation being carried out, while
# $mt indicates the main table on which to join ('c' for coll_matrix, 's' for
# coll_bins, 'o' for occ_matrix).

sub generateCollFilters {

    my ($request, $tables_ref) = @_;
    
    my $dbh = $request->get_connection;
    my @filters;
    
    # The following has been moved to 'generateOccFilters' in OccurrenceData.pm.
    
    # If our tables include the occurrence matrix, we must check the 'idtype'
    # parameter. 
    
    # if ( ($tables_ref->{o} || $tables_ref->{tf} || $tables_ref->{t} || $tables_ref->{oc}) &&
    #      ! $tables_ref->{ds} )
    # {
    # 	my $ident = $request->clean_param('idtype');
	
    # 	if ( $ident eq '' || $ident eq 'latest' )
    # 	{
    # 	    push @filters, "o.latest_ident = true";
    # 	}
	
    # 	elsif ( $ident eq 'orig' )
    # 	{
    # 	    push @filters, "o.reid_no = 0";
    # 	}
	
    # 	elsif ( $ident eq 'reid' )
    # 	{
    # 	    push @filters, "(o.reid_no > 0 or (o.reid_no = 0 and o.latest_ident = false))";
    # 	}
	
    # 	elsif ( $ident eq 'all' )
    # 	{
    # 	    # we need do nothing in this case
    # 	}
    # }
    
    # Check for a 'ref_id' parameter.
    
    if ( my @reflist = $request->clean_param_list('ref_id') )
    {
	my $refstring = join(',', @reflist);
	push @filters, "c.reference_no in ($refstring)";
	$tables_ref->{c} = 1;
    }
    
    return @filters;
}


# generateStrataFilters ( tables_ref )
# 
# Generate a list of filter clauses that will help to select the appropriate
# set of records.  This routine only handles parameters that are specific to
# strata.  If $is_auto is 'auto', then add a % wildcard to the end of the name.

sub generateStrataFilters {

    my ($request, $tables_ref, $is_auto) = @_;
    
    my $dbh = $request->get_connection;
    my @filters;
    
    # Check for parameter 'name'.
    
    if ( my @names = $request->clean_param_list('name') )
    {
	push @filters, $request->generate_stratname_filter('cs', \@names);
    }
    
    # if ( my $name = $request->clean_param('name') )
    # {
    # 	$name .= '%' if defined $is_auto && $is_auto eq 'auto';
    # 	my $quoted = $dbh->quote($name);
    # 	push @filters, "cs.name like $quoted";
    # }
    
    # Check for parameter 'rank'.
    
    if ( my $rank = $request->clean_param('rank') )
    {
	my $quoted = $dbh->quote($rank);
	push @filters, "cs.rank = $quoted";
    }
    
    return @filters;
}


# [Changed by Claude under the guidance of Michael McClennen: the optional argument
# $param gives the name of the parameter for the warning, which was always 'strat'. The
# characters of each name that have a meaning in a regular expression are escaped, so
# that they match themselves. A name such as 'Hell(' got a 500 response.]
# 
# [Added by Claude under the guidance of Michael McClennen: if the optional argument
# $combine is 'and', the names of each rank are combined with 'or', and the resulting
# clauses for groups, formations and members are combined with 'and', so that a
# collection must match one of the names given for each rank. The names without a rank
# make one more clause, which matches any rank. Otherwise all of the clauses are combined
# with 'or', as before.]

sub generate_stratname_filter {
    
    my ($request, $mt, $names_ref, $rank, $param, $combine) = @_;
    
    $param ||= 'strat';
    
    my $dbh = $request->get_connection;
    
    my (@groups, @formations, @members, @any_rank, @clauses, $negate);

    $negate = '';
    
    if ( $names_ref->[0] =~ qr{ ^ ! (.*) }xs )
    {
	$negate = 'not '; $names_ref->[0] = $1;
    }
    
    foreach my $name ( @$names_ref )
    {
	$name =~ s/^\s+//;
	$name =~ s/\s+$//;
	$name =~ s/\s+/ /g;
	
	next unless defined $name && $name ne '';
	
	unless ( $name =~ /[a-zA-Z]/ )
	{
	    $request->add_warning("bad value '$name' for parameter '$param', " .
				  "must contain at least one letter");
	    next;
	}
	
	$name =~ s/([\\.^\$|?*+()\[\]{}])/\\$1/g;
	$name =~ s/%/.*/g;
	$name =~ s/_/./g;
	
	if ( $name =~ qr{ ^ (.*?) \s+ (fm|mbr|gp) $ }xsi )
	{
	    $name = $1;
	    my $rank = $2;
	    
	    if ( lc $rank eq 'fm' )
	    {
		push @formations, $name;
	    }
	    
	    elsif ( lc $rank eq 'mbr' )
	    {
		push @members, $name;
	    }
	    
	    else # ( lc $rank eq 'gp' )
	    {
		push @groups, $name;
	    }
	}

	elsif ( defined $rank && $rank eq 'group' )
	{
	    push @groups, $name;
	}

	elsif ( defined $rank && $rank eq 'formation' )
	{
	    push @formations, $name;
	}

	elsif ( defined $rank && $rank eq 'member' )
	{
	    push @members, $name;
	}

	elsif ( $combine && $combine eq 'and' )
	{
	    push @any_rank, $name;
	}
	
	else
	{
	    push @groups, $name;
	    push @formations, $name;
	    push @members, $name;
	}
    }

    if ( @groups )
    {
	my $regex = $dbh->quote(join('|', @groups));
	
	push @clauses, "cs.grp rlike $regex";
    }

    if ( @formations )
    {
	my $regex = $dbh->quote(join('|', @formations));
	
	push @clauses, "cs.formation rlike $regex";
    }

    if ( @members )
    {
	my $regex = $dbh->quote(join('|', @members));
	
	push @clauses, "cs.member rlike $regex";
    }
    
    if ( @any_rank )
    {
	my $regex = $dbh->quote(join('|', @any_rank));
	
	push @clauses, "(cs.grp rlike $regex or cs.formation rlike $regex or " .
	    "cs.member rlike $regex)";
    }

    unless ( @clauses )
    {
	push @clauses, "cs.grp = '_NOTHING_'";
    }    
    
    my $operator = $combine && $combine eq 'and' ? ' and ' : ' or ';
    
    my $clause = "${negate}(" . join( $operator, @clauses ) . ')';
    
    return $clause;
}


# generate_strata_auto_filters ( main_table )
# 
# Generate filters for strata auto-completion (as opposed to listing, which is handled above).

sub generate_strata_auto_filters {
    
    my ($request, $mt) = @_;
    
    my $dbh = $request->get_connection;
    
    my @filters;
    
    my $name = $request->clean_param('name');
    my $rank = $request->clean_param('rank');
    
    # [Changed by Claude under the guidance of Michael McClennen: the exception is thrown.
    # It was returned, and then used as a filter, so that a name shorter than 3 characters
    # got a 500 response.]
    
    unless ( $name && length($name) >= 3 )
    {
	die $request->exception(400, "You must specify at least 3 characters to be matched against strata names");
    }
    
    # [Changed by Claude under the guidance of Michael McClennen: the documented suffixes
    # 'g' and 'f' are recognized, and 'm' for members. A name such as 'Hell f' matched
    # nothing.]
    
    if ( $name =~ /^(.*?)\s+(f|fm|formation|g|gp|grp|group|m|mbr|member)[.]?$/i )
    {
	$rank = $2;
	$name = $1;
    }

    if ( $rank )
    {
	if ( $rank =~ /^f/i )
	{
	    push @filters, "rank = 'Fm'";
	}
	
	elsif ( $rank =~ /^g/i )
	{
	    push @filters, "rank = 'Gp'";
	}
	
	elsif ( $rank =~ /^m/i )
	{
	    push @filters, "rank = 'Mbr'";
	}
	
	else
	{
	    die $request->exception('400', "Unknown rank '$rank'");
	}
    }
    
    $name =~ s/\s+$//;
    $name =~ s/^\s+//;
    
    my $quoted_name = $dbh->quote("${name}%");
    
    push @filters, "$mt.name like $quoted_name";
    
    # Now check for the lat/lng parameters and add the necessary filters.  Note that we are
    # filtering for any stratum whose range *overlaps* the specified region.
    
    my $x1 = $request->clean_param('lngmin');
    my $x2 = $request->clean_param('lngmax');
    my $y1 = $request->clean_param('latmin');
    my $y2 = $request->clean_param('latmax');
    
    # If longitude bounds were specified, add filters for them.
    
    if ( $x1 ne '' && $x2 ne '' && ! ( $x1 == -180 && $x2 == 180 ) )
    {
	# If the longitude coordinates do not fall between -180 and 180,
	# adjust them so that they do.
	
	if ( $x1 < -180.0 )
	{
	    $x1 = $x1 + ( POSIX::floor( (180.0 - $x1) / 360.0) * 360.0);
	}
	
	if ( $x2 < -180.0 )
	{
	    $x2 = $x2 + ( POSIX::floor( (180.0 - $x2) / 360.0) * 360.0);
	}
	
	if ( $x1 > 180.0 )
	{
	    $x1 = $x1 - ( POSIX::floor( ($x1 + 180.0) / 360.0 ) * 360.0);
	}
	
	if ( $x2 > 180.0 )
	{
	    $x2 = $x2 - ( POSIX::floor( ($x2 + 180.0) / 360.0 ) * 360.0);
	}
	
	# If $x1 < $x2, then we query on a single range defined by
	# those coordinates.
	
	if ( $x1 <= $x2 )
	{
	    $request->add_warning("The values of 'lngmin' and 'lngmax' are equal, " .
				  "so only records with that exact longitude will be selected")
		if $x1 == $x2;
	    
	    push @filters, "$mt.lng_max > $x1 and $mt.lng_min < $x2";
	}
	
	# Otherwise, our range crosses the antimeridian and so must be
	# split in two.
	
	else
	{
	    push @filters, "($mt.lng_max > $x1 or $mt.lng_min < $x2)";
	}
    }
    
    # If latitude bounds were specified, add filters for them.
    # [Changed by Claude under the guidance of Michael McClennen: a bound of 0 is applied.
    # It was ignored, so that 'latmax=0' selected strata in the northern hemisphere.]
    
    if ( defined $y1 && $y1 ne '' && $y1 < 90.0 && $y1 > -90.0 )
    {
	push @filters, "$mt.lat_max > $y1";
    }
    
    if ( defined $y2 && $y2 ne '' && $y2 < 90.0 && $y2 > -90.0 )
    {
	push @filters, "$mt.lat_min < $y2";
    }
    
    if ( defined $y1 && defined $y2 && $y1 ne '' && $y2 ne '' && $y1 > $y2 )
    {
	$request->add_warning("The minimum latitude specified is greater than the maximum latitude specified, so no records will be selected");
    }
    
    return @filters;
}

# generateAccessFilter ( mt, tables_ref )
# 
# Generate a filter clause that will select only collections that the
# requestor is allowed to access.  This determination is made by checking for
# a PBDB Classic login cookie.

sub generateAccessFilter {
    
    my ($request, $mt, $tables_ref, $force_private) = @_;
    
    # First check to see if the 'private' parameter was included in this
    # request.  If not, then return a filter that will select only public
    # data.
    
    unless ( $request->clean_param('private') || $force_private )
    {
	# [Added by Claude under the guidance of Michael McClennen: a summary query
	# ($mt 's') uses the access level of the summary bins unless it needs the
	# collection matrix anyway. Adding 'c' made colls/summary and occs/geosum count
	# every collection in each bin, so that 'interval' and the other filters on the
	# bins were ignored in the counts.]
	
	if ( $mt eq 's' && ! $tables_ref->{c} )
	{
	    return ("s.access_level = 0", '');
	}
	
	$tables_ref->{c} = 1;
	return ("c.access_level = 0", '');
    }
    
    # Next see if we have a login cookie from Classic.  If so, extract the
    # authorizer_no and is_super values from the corresponding record in the
    # 'session_data' table.
    
    my ($user_id, $authorizer_no, $enterer_no, $is_super, $coll_perm);
    
    my $dbh = $request->get_connection;
    
    if ( my $cookie_id = Dancer::cookie('session_id') )
    {
	my $session_id = $dbh->quote($cookie_id);
	
	my $sql = "SELECT user_id, authorizer_no, enterer_no, superuser, p.permission
		FROM $TABLE{SESSION_DATA} as s left join $TABLE{TABLE_PERMS} as p
			on p.person_no = s.enterer_no and p.table_name = 'COLLECTION_DATA'
			and p.permission <> ''
		WHERE session_id = $session_id";
	
	$request->debug_line("$sql\n") if $request->debug;
	
	($user_id, $authorizer_no, $enterer_no, $is_super, $coll_perm) =
	    $dbh->selectrow_array($sql);
	
	$sql = "UPDATE $TABLE{SESSION_DATA} SET record_date = now()
		WHERE session_id = $session_id";
	
	$request->debug_line("$sql\n") if $request->debug;
	
	$dbh->do($sql);
    }
    
    # else
    # {
    # 	print STDERR "cookie: NONE\n";
    # }
    
    # If we don't have a recognizable cookie that corresponds to a session
    # still in the table, then abort!
    
    unless ( $authorizer_no && $authorizer_no =~ /^\d+$/ )
    {
	if ( $user_id ) {
	    $request->add_warning("W_NOT_CONTRIBUTOR: you are not a database contributor, so you have no access to private data.");
	} else {
	    $request->add_warning("W_NOT_AUTHENTICATED: you are not logged in, so you have no access to private data");
	}
	
	# [Changed by Claude under the guidance of Michael McClennen: the filter on the
	# collection record also selects the collections whose release date has passed,
	# as c.access_level = 0 does.]
	
	if ( $tables_ref->{c} ) {
	    return ("c.access_level = 0", '');
	} else {
	    $tables_ref->{cc} = 1;
	    return ("(cc.access_level = 'the public' or cc.release_date < now())", '');
	}
    }
    
    # If we get here, then the requestor has some ability to see private data.
    # We need to select additional fields so that the record permission can be
    # properly reported, and also add additional filters to ensure that only
    # records which the requestor has permission to see are returned.
    
    $request->{my_admin} = ($is_super || $coll_perm && $coll_perm eq 'admin') ? 'admin' : '';
    $tables_ref->{cc} = 1;
    
    # If the requestor has superuser privilege, they can access anything.  But we still need the
    # access-control fields so that we can report the permissions on each individual record.
    
    my $fields = ", c.access_level, " .
	"if(cc.authorizer_no = '$enterer_no' or cc.enterer_no = '$enterer_no', 1, '') as is_owner, " .
	"if(cc.access_level = 'group members', cc.research_group, '') as access_resgroup";
    
    if ( $is_super )
    {
	if ( $tables_ref->{c} )
	{
	    return ("c.access_level = c.access_level", $fields);
	}
	
	else
	{
	    return ("cc.access_level = cc.access_level", $fields);
	}
    }
    
    # Otherwise, we need to filter by release date, authorizer_no, and/or research group.
    
    else
    {
	my @clauses = "cc.release_date < now()";
	
	if ( $tables_ref->{c} )
	{
	    push @clauses, "c.access_level <= 1";
	}
	
	else
	{
	    push @clauses, "cc.access_level in ('the public', 'database members')";
	}
	
	# my $sql = "SELECT authorizer_no FROM permissions WHERE modifier_no=$authorizer_no";
	
	# my ($permlist) = $dbh->selectcol_arrayref($sql);

	# push @$permlist, $authorizer_no unless any { $_ == $authorizer_no } @$permlist;
	
	# my $perm_string = join(',', @$permlist);
	# push @clauses, "cc.authorizer_no in ($perm_string)";

	push @clauses, "cc.authorizer_no = '$authorizer_no'";
	push @clauses, "cc.enterer_no = '$enterer_no'";
	
	my $sql = "SELECT research_group FROM $TABLE{PERSON_DATA} WHERE person_no=$authorizer_no";
	
	my ($grouplist) = $dbh->selectrow_array($sql);
	
	if ( $grouplist && $grouplist =~ /^[\w,-]+$/ )
	{
	    $grouplist =~ s/,/|/g;
	    push @clauses, "cc.access_level = 'group members' and cc.research_group rlike '$grouplist'";
	}
	
	my $filter = "(" . join(' or ', @clauses) . ")";
	
	return ($filter, $fields);
    }
}


# generateMainFilters ( op, mt, tables_ref )
# 
# Generate a list of filter clauses that will be used to generate the
# appropriate result set.  This routine handles parameters that are part of
# the 'main_selector' ruleset, applicable to both collections and occurrences.
# 
# Any additional tables that are needed will be added to the hash specified by
# $tables_ref.  The parameter $op is the operation being carried out, while
# $mt indicates the main table on which to join ('c' for coll_matrix, 's' for
# coll_bins, 'o' for occ_matrix).

sub generateMainFilters {

    # [Changed by Claude under the guidance of Michael McClennen: the options hash was
    # added. If 'no_published' is set, the parameter 'published' is left for the caller.]
    
    my ($request, $op, $mt, $tables, $options) = @_;
    
    $options ||= { };
    
    my $dbh = $request->get_connection;
    my $taxonomy = $request->{my_taxonomy} ||= Taxonomy->new($dbh, 'taxon_trees');
    my @filters;
    
    # Check for parameter 'clust_id'
    
    if ( my @clusters = $request->safe_param_list('clust_id') )
    {
	my $id_list = $request->check_values($dbh, \@clusters, 'bin_id', 'coll_bins', 
					     "Unknown summary cluster '%'");
	
	# If the result is -1, that means that only invalid identifiers were
	# specified.  So add a filter that will select nothing.
	
	if ( $id_list eq '-1' )
	{
	    $request->add_warning("no valid cluster identifiers were given");
	    push @filters, "c.collection_no = -1";
	}
	
	elsif ( $op eq 'summary' )
	{
	    push @filters, "s.bin_id in ($id_list)";
	}

	else
	{
	    my %clusters;
	    my @clust_filters;
	    
	    foreach my $cl (@clusters)
	    {
		my $cl1 = substr($cl, 0, 1);
		push @{$clusters{$cl1}}, $cl if $cl1 =~ /[0-9]/;
	    }
	    
	    foreach my $k (keys %clusters)
	    {
		next unless @{$clusters{$k}};
		my $list = join(q{,}, @{$clusters{$k}});
		push @clust_filters, "c.bin_id_$k in ($list)";
	    }
	    
	    # If no valid filter was generated, then add one that will return
	    # 0 results.
	    
	    if ( @clusters == 0 || $MAX_BIN_LEVEL == 0 )
	    {
		push @filters, "c.collection_no = -1";
	    }
	    
	    else
	    {
		push @filters, @clust_filters;
	    }
	    
	    $tables->{non_summary} = 1;
	}
    }
    
    # Check for parameter 'coll_id', If the parameter was given but no value was
    # found, then add a clause that will generate an empty result set.
    
    if ( my @colls = $request->safe_param_list('coll_id') )
    {
	my $id_list = $request->check_values($dbh, \@colls, 'collection_no', 'collections', 
					     "Unknown collection '%'");
	
	# If the result is -1, that means that only invalid identifiers were
	# specified. In that case, include a filter that will return no results.
	
	if ( $id_list eq '-1' )
	{
	    $request->add_warning("no valid collection identifiers were given");
	    push @filters, "c.collection_no = -1";
	}
	
	# elsif ( $op eq 'summary' )
	# {
	#     $tables->{non_summary} = 1;
	#     $tables->{cm} = 1;
	#     push @filters, "cm.collection_no in ($id_list)";
	# }
	
	else
	{
	    push @filters, "c.collection_no in ($id_list)";
	    $tables->{c} = 1;
	    $tables->{non_summary} = 1;
	}
    }
    
    # Check for parameter 'any_ref_id', which selects the collections for which any of the
    # given references is the primary or a secondary reference. If no valid value was
    # found, the filter selects nothing. [Added by Claude under the guidance of Michael
    # McClennen]
    
    if ( my @refs = $request->clean_param_list('any_ref_id') )
    {
	my $ref_list = join(',', grep { /^\d+$/ && $_ > 0 } @refs) || '-1';
	
	push @filters, "(c.reference_no in ($ref_list) or c.collection_no in " .
	    "(SELECT collection_no FROM $TABLE{COLLECTION_REFS} WHERE reference_no in ($ref_list)))";
	$tables->{c} = 1;
	$tables->{non_summary} = 1;
    }
    
    # Check for parameters 'coll_match' and 'coll_re'.
    
    if ( my $coll_match = $request->clean_param('coll_match') )
    {
	my $quoted = $dbh->quote("%${coll_match}%");

	$tables->{c} = 1;
	$tables->{cc} = 1;
	push @filters, "(cc.collection_name like $quoted or cc.collection_aka like $quoted)";
    }
    
    if ( my $coll_re = $request->clean_param('coll_re') )
    {
	my $quoted = $dbh->quote($coll_re);

	$tables->{c} = 1;
	$tables->{cc} = 1;
	push @filters, "(cc.collection_name rlike $quoted or cc.collection_aka rlike $quoted)";
    }
    
    # Check for parameter 'coll_range'.
    
    if ( my $coll_range = $request->clean_param('coll_range') )
    {
	my @ranges = grep { /\d/ } split(/\s*,\s*/, $coll_range);
	my @range_filters;

	foreach my $r ( @ranges )
	{
	    if ( $r =~ / ^ \s* (\d+) \s* - \s* (\d+) \s* $ /xs )
	    {
		push @range_filters, "c.collection_no between '$1' and '$2'";
	    }
	    
	    elsif ( $r =~ / ^ \s* (\d+) \s* $ /xs )
	    {
		push @range_filters, "c.collection_no = '$1'";
	    }

	    else
	    {
		$request->add_error("E_PARAM: '$r' is not a valid collection range");
	    }
	}

	if ( @range_filters )
	{
	    push @filters, '(' . join(' or ', @range_filters) . ')';
	}
    }
    
    # Check for parameter 'research_group'.
    
    if ( my $resgroup = $request->clean_param('research_group') )
    {
	my $negate = '';
	
	if ( $resgroup =~ /^!(.*)/ )
	{
	    $negate = 'not ';
	    $resgroup = $1;
	}
	
	my $quoted = $dbh->quote($resgroup);

	$tables->{c} = 1;
	$tables->{cc} = 1;
	push @filters, "${negate}find_in_set(cc.research_group,$quoted)";
    }
    
    # Check for parameters 'base_name', 'taxon_name', 'match_name',
    # 'base_id', 'taxon_id'
    
    my ($taxon_name, $taxon_field, @taxon_nos, $value, @values);
    my (@include_taxa, @exclude_taxa, $no_synonyms, $as_entered,
	$all_children, $do_match, $ident_used);
    my (@taxon_warnings);
    
    if ( $value = $request->clean_param('base_name') )
    {
	$taxon_name = $value;
	$taxon_field = 'base_name';
	$all_children = 1;
	$no_synonyms = $request->clean_param('immediate');
	$as_entered = $request->clean_param('as_entered');
	$tables->{o} = 1 unless $op eq 'prevalence' || $op eq 'quickdiv';
    }
    
    elsif ( $value = $request->clean_param('match_name') )
    {
	$taxon_name = $value;
	$taxon_field = 'match_name';
	$do_match = 1;
	$no_synonyms = 1;
	$as_entered = 1;
	$tables->{o} = 1 unless $op eq 'prevalence' || $op eq 'quickdiv';
    }
    
    elsif ( $value = $request->clean_param('taxon_name') )
    {
	$taxon_name = $value;
	$taxon_field = 'taxon_name';
	$no_synonyms = $request->clean_param('immediate');
	$as_entered = $request->clean_param('as_entered');
	$tables->{o} = 1 unless $op eq 'prevalence' || $op eq 'quickdiv';
    }
    
    elsif ( @values = $request->safe_param_list('base_id') )
    {
	@taxon_nos = @values;
	$all_children = 1;
	$no_synonyms = $request->clean_param('immediate');
	$as_entered = $request->clean_param('as_entered');
	$tables->{o} = 1 unless $op eq 'prevalence' || $op eq 'quickdiv';
    }
    
    elsif ( @values = $request->safe_param_list('taxon_id') )
    {
	@taxon_nos = @values;
	$no_synonyms = $request->clean_param('immediate');
	$as_entered = $request->clean_param('as_entered');
	$tables->{o} = 1 unless $op eq 'prevalence' || $op eq 'quickdiv';
    }
    
    # If a name was specified, we start by resolving it.  The resolution is
    # slightly different for 'match_name' than for the others.
    
    if ( $taxon_name )
    {
	# If the specified name contains modifiers, we will need to do a query
	# on the occurrence name component fields.
	
	if ( $taxon_name =~ / \bn[.] | \bsensu\b | " | < | \bcf[.] | \baff[.] | \bs[.] |
			      \bvar\b | \bforma\b | \bmorph\b | \bmut\b /x )
	{
	    @include_taxa = ();
	}
	
	# If we are doing a syntactic match, get all matching names and ignore exclusions.
	
	elsif ( $do_match )
	{
	    my @taxa;
	    my $debug_out; $debug_out = sub { $request->{ds}->debug_line($_[0]); } if $request->debug;
	    
	    @taxa = $taxonomy->resolve_names($taxon_name, { fields => 'RANGE,ATTR',
							    all_names => 1, 
							    debug_mode => $request->debug });
	    push @taxon_warnings, $taxonomy->list_warnings;
	    
	    @include_taxa = grep { ! $_->{exclude} } @taxa;
	}
	
	# Otherwise, get all matches for each given name. We will need to
	# collect included and excluded names separately.
	
	else
	{
	    my @taxa;
	    my $current = $no_synonyms ? '' : 1;
	    
	    @taxa = $taxonomy->resolve_names($taxon_name, { fields => 'RANGE,ATTR',
							    all_names => 1,
							    # current => $current,
							    debug_mode => $request->debug });
	    
	    push @taxon_warnings, $taxonomy->list_warnings;
	    
	    @include_taxa = grep { ! $_->{exclude} } @taxa;
	    @exclude_taxa = grep { $_->{exclude} } @taxa;
	    
	    # If 'exact' was specified, then we just use the names as specified.  But if we are
	    # going to be looking at the whole subtree, we also need to exclude junior synonyms
	    # explicitly.  This is because junior synonyms are linked into the tree as if they
	    # were children.
	    
	    if ( $no_synonyms )
	    {
		if ( $all_children )
		{
		    push @exclude_taxa, $taxonomy->list_taxa('juniors', \@include_taxa,
							     { fields => 'RANGE,ATTR',
							       debug_mode => $request->debug });
		}
	    }
	    
	    # Otherwise, we need to consider all synonyms.  If we are looking at the whole
	    # subtree, it is sufficient to just take the senior synonyms.
	    
	    elsif ( $all_children )
	    {
		@include_taxa = $taxonomy->list_taxa('senior', \@include_taxa,
						     { fields => 'RANGE,ATTR',
						       debug_mode => $request->debug });
		@exclude_taxa = $taxonomy->list_taxa('senior', \@exclude_taxa,
						     { fields => 'RANGE,ATTR',
						       debug_mode => $request->debug })
		    if @exclude_taxa;
	    }
	    
	    # Otherwise, we want all synonyms of the included taxa.  We can ignore exclusions.
	    
	    else
	    {
		@include_taxa = $taxonomy->list_taxa('synonyms', \@include_taxa,
						     { fields => 'RANGE,ATTR',
						       debug_mode => $request->debug });
	    }
	}
    }
    
    elsif ( @taxon_nos )
    {
	if ( $no_synonyms )
	{
	    @include_taxa = $taxonomy->list_taxa('exact', \@taxon_nos,
						 { fields => 'RANGE,ATTR',
						   debug_mode => $request->debug });
	}
	
	elsif ( $all_children )
	{
	    @include_taxa = $taxonomy->list_taxa('senior', \@taxon_nos,
						 { fields => 'RANGE,ATTR',
						   debug_mode => $request->debug });
	}
	
	else
	{
	    @include_taxa = $taxonomy->list_taxa('synonyms', \@taxon_nos,
						 { fields => 'RANGE,ATTR',
						   debug_mode => $request->debug });
	}
    }
    
    # Then get the records for excluded taxa.  But only if there are any
    # included taxa in the first place.
    
    if ( @include_taxa )
    {
	if ( my @exclude_nos = $request->clean_param_list('exclude_id') )
	{
	    push @exclude_taxa, $taxonomy->list_taxa('exact', \@exclude_nos,
						     { fields => 'RANGE,ATTR',
						       debug_mode => $request->debug });
	}
    }
    
    # Then construct the necessary filters for included taxa
    
    if ( @include_taxa && $all_children )
    {
	my @include_filters;
	
	foreach my $t ( @include_taxa )
	{
	    if ( $t->{lft} && $t->{rgt} )
	    {
		push @include_filters, "t.lft between '$t->{lft}' and '$t->{rgt}'";
		$tables->{t_lft} = 1;
	    }
	    
	    elsif ( $t->{orig_no} )
	    {
		push @include_filters, "t.orig_no = '$t->{orig_no}'", "t.accepted_no = '$t->{orig_no}'";
	    }
	}
	
	if ( @include_filters == 1 )
	{
	    push @filters, @include_filters;
	}

	elsif ( @include_filters > 1 )
	{
	    push @filters, '(' . join(' or ', @include_filters) . ')';
	}
	
	$tables->{o} = 1 unless $op eq 'prevalence' || $op eq 'quickdiv';
	$tables->{tf} = 1;
	$tables->{non_geo_filter} = 1;
	$request->{my_base_taxa} = [ @include_taxa, @exclude_taxa ];
    }
    
    elsif ( @include_taxa )
    {
	my $taxon_list = join ',', map { $_->{orig_no} } @include_taxa;
	push @filters, "(t.accepted_no in ($taxon_list) or t.orig_no in ($taxon_list))";
	$tables->{o} = 1;
	$tables->{tf} = 1;
	$tables->{non_geo_filter} = 1;
	$tables->{non_summary} = 1;
	$request->{my_taxa} = [ @include_taxa, @exclude_taxa ];
	
	my $min_rank;
	
	foreach my $t ( @include_taxa )
	{
	    $min_rank = $t->{taxon_rank} if ! defined($min_rank) || $t->{taxon_rank} < $min_rank;
	}
	
	if ( $min_rank >= 4 )
	{
	    push @filters, "o.species_name in ('sp.', 'spp.', 'indet.','')";
	    push @filters, "o.subgenus_name = ''" if $min_rank >= 5;
	}
	
	elsif ( $min_rank == 3 )
	{
	    push @filters, "o.subspecies_name in ('subsp.', '')";
	}
    }
    
    # If a name was given and no matching taxa were found, we need to query by
    # genus_name/species_name instead.  But if the operation is "prevalence"
    # or "diversity" then just abort with a warning.  We call this the
    # "identification branch".
    
    if ( $taxon_name && ( $as_entered || ! @include_taxa ) )
    {
	if ( $op eq 'prevalence' || $op eq 'diversity' )
	{
	    $request->add_warning(@taxon_warnings) if @taxon_warnings;
	    return "t.lft = -1";
	}
	
	$ident_used = 1;
	
	my @exact_genera;
	my @wildcard_genera;
	my @name_clauses;
	
	my @raw_names = ref $taxon_name eq 'ARRAY' ? @$taxon_name : split qr{\s*,\s*}, $taxon_name;
	
	foreach my $name ( @raw_names )
	{
	    # If a selector was given and $as_entered true and we have some included
	    # taxa, then we are good to go. Otherwise, ignore this name. In this case
	    # the name wasn't found under the selector, which means we have no way to
	    # select between identifications that are supposed to fall under the
	    # selector and those that aren't.
	    
	    if ( $name =~ /:/ )
	    {
		next unless $as_entered && @include_taxa;
		
		# Remove the selector, so that we can just check the genus and species.
		
		$name =~ s/^.*://;
	    }
	    
	    # Remove exclusions
	    
	    $name =~ s{ \^ .* }{}xs;
	    
	    # Then test for syntax and add the corresponding filters.
	    
	    my ($genus_name, $genus_reso, $subgenus_name, $subgenus_reso,
		$species_name, $species_reso, $subspecies_name, $subspecies_reso) =
		    parseIdentifiedName($name, { debug_out => ($request->debug ? $request :
							       undef),
						 loose => 1,
						 wildcards => 1 });
	    
	    if ( ref $genus_name )
	    {
		$request->add_error("E_FORMAT: Field '$taxon_field': $genus_name->{error}");
		die $request->exception(400, "Bad request");
	    }
	    
	    else
	    {
		my @name_filters;
		
		# my $main = $1;
		# my $subgenus = $2 if defined $2;
		# my $species = (defined $4 ? "$3 $4" : $3) if defined $3;
		
		# $main =~ s/\./%/g;
		# $subgenus =~ s/\./%/g if defined $subgenus;
		# $species =~ s/\./%/g if defined $species;
		
		if ( $genus_name !~ /^[%_]+$/ )
		{
		    my $quoted_genus = $dbh->quote($genus_name);
		    push @name_filters, "o.genus_name like $quoted_genus"
		}
		
		if ( $genus_reso )
		{
		    my $quoted_reso = $dbh->quote($genus_reso);
		    push @name_filters, "o.genus_reso = $quoted_reso";
		}
		
		if ( $subgenus_name && $subgenus_name !~ /^[%_]+$/ )
		{
		    my $quoted_subgenus = $dbh->quote($subgenus_name);
		    push @name_filters, "o.subgenus_name like $quoted_subgenus";
		}
		
		elsif ( ! $subgenus_name && ! $all_children )
		{
		    push @name_filters, "o.subgenus_name = ''";
		}
		
		if ( $subgenus_reso )
		{
		    my $quoted_reso = $dbh->quote($subgenus_reso);
		    push @name_filters, "o.subgenus_reso = $quoted_reso";
		}
		
		if ( $species_name && $species_name !~ /^[%_]+$/ )
		{
		    my $quoted_species = $dbh->quote($species_name);
		    push @name_filters, "o.species_name like $quoted_species";
		}
		
		elsif ( ! $species_name && ! $all_children )
		{
		    push @name_filters, "o.species_name in ('sp.', 'spp.', 'indet.')";
		}
		
		if ( $species_reso )
		{
		    my $quoted_reso = $dbh->quote($species_reso);
		    push @name_filters, "o.species_reso = $quoted_reso";
		}
		
		if ( $subspecies_name && $subspecies_name !~ /^[%_]$/ )
		{
		    my $quoted_subspecies = $dbh->quote($subspecies_name);
		    push @name_filters, "o.subspecies_name like $quoted_subspecies";
		}
		
		# [Changed by Claude under the guidance of Michael McClennen: a species name
		# ending in a wildcard also matches subspecies, as it does for taxa/list.
		# 'Canis %' and 'Canis lupus%' left out every subspecies identification.]
		
		elsif ( ! $subspecies_name && ! $all_children && ($species_name // '') !~ /%$/ )
		{
		    push @name_filters, "o.subspecies_name in ('subsp.', '')";
		}
		
		if ( $subspecies_reso )
		{
		    my $quoted_reso = $dbh->quote($subspecies_reso);
		    push @name_filters, "o.subspecies_reso = $quoted_reso";
		}
		
		if ( @name_filters > 1 )
		{
		    push @name_clauses, '(' . join(' and ', @name_filters) . ')';
		}
		
		elsif ( @name_filters )
		{
		    push @name_clauses, $name_filters[0];
		}
	    }
	}
	
	# # All of the exact genus names can be combined into a single 'in' clause.
	
	# if ( @exact_genera )
	# {
	#     my $list = join(',', @exact_genera);
	#     push @name_clauses, "o.genus_name in ($list)";
	# }
	
	# If we have more than one clause, add their disjunction to the filter
	# list.  We need to add table 'oc' to the join set, and we also set
	# the 'unknown_taxon' flag so that the code for generating the query
	# string will know to do any necessary reformatting.
	
	if ( @name_clauses > 1 )
	{
	    push @filters, '(' . join(' or ', @name_clauses) . ')';
	    $tables->{oc} = 1;
	}
	
	# If we have a single clause, just add it to the filter list.
	
	elsif ( @name_clauses )
	{
	    push @filters, $name_clauses[0];
	    $tables->{oc} = 1;
	}
	
	# If we did not find any valid names, then add a filter clause that
	# will guarantee an empty result set.
	
	else
	{
	    push @filters, "o.orig_no = -1";
	    $tables->{o} = 1;
	}
	
	$tables->{non_summary} = 1;
    }
    
    # If a number was given but it does not exist in the hierarchy, add a
    # filter that will guarantee no results.

    if ( @taxon_nos && ! @include_taxa )
    {
	push @filters, "o.orig_no = -1";
	$tables->{non_summary} = 1;
    }
    
    # Now add filters for excluded taxa.  But only if there is at least one
    # included taxon as well.
    
    if ( @exclude_taxa && @include_taxa )
    {
	my @exclude_filters;
	
	foreach my $t ( @exclude_taxa )
	{
	    if ( $t->{lft} && $t->{rgt} )
	    {
		push @exclude_filters, "t.lft not between '$t->{lft}' and '$t->{rgt}'";
		$tables->{t_lft} = 1;
	    }
	    
	    elsif ( $t->{orig_no} )
	    {
		push @exclude_filters, "t.orig_no <> '$t->{orig_no}'", "t.accepted_no <> '$t->{orig_no}'";
	    }
	}
	
	push @filters, @exclude_filters;
	$request->{my_excluded_taxa} = \@exclude_taxa;
	$tables->{tf} = 1;
    }
    
    # If any warnings occurred, pass them on.
    
    $request->add_warning(@taxon_warnings) if @taxon_warnings;
    
    # Check for parameter 'taxon_reso'.  But not if we took the "identification
    # branch" because in that case it has already been handled.
    
    my $taxonres = $request->clean_param('idreso');
    
    if ( $taxonres && ! $ident_used )
    {
	if ( $taxonres eq 'species' )
	{
	    push @filters, "tv.rank <= 3";
	    $tables->{tv} = 1;
	    $tables->{o} = 1;
	}
	
	elsif ( $taxonres eq 'genus' || $taxonres eq 'lump_genus' || $taxonres eq 'lump_gensub' )
	{
	    push @filters, "tv.rank <= 5";
	    $tables->{tv} = 1;
	    $tables->{o} = 1;
	}
	
	elsif ( $taxonres eq 'family' || $taxonres eq 'lump_family' )
	{
	    push @filters, "(tv.rank <= 9 or ph.family_no is not null)";
	    $tables->{tv} = 1;
	    $tables->{ph} = 1;
	    $tables->{o} = 1;
	}
    }
    
    # Check for parameter 'taxon_status'
    
    my $taxon_status = $request->clean_param('taxon_status');
    
    if ( $tables->{tf} && $taxon_status )
    {
	my $filter = $Taxonomy::STATUS_FILTER{$taxon_status};
	
	die "bad taxon status '$taxon_status'\n" unless $filter;
	
	push @filters, $filter;
	$tables->{o} = 1;
    }
    
    # Check for parameter 'pres'
    
    my @pres = $request->clean_param_list('pres');
    
    if ( @pres )
    {
	my (%pres);
	
	foreach my $v (@pres)
	{
	    $pres{$v} = 1 if $v && $v ne '';
	}
	
	if ( %pres && ! $pres{all} )
	{
	    $tables->{v} = 1;
	    $tables->{o} = 1;
	    
	    my @keys = keys %pres;
	    
	    if ( @keys == 1 )
	    {
		if ( $keys[0] eq 'regular' )
		{
		    push @filters, "not(v.is_trace or v.is_form)";
		    $tables->{v} = 1;
		}
		
		elsif ( $keys[0] eq 'form' )
		{
		    push @filters, "v.is_form";
		    $tables->{v} = 1;
		}
		
		elsif ( $keys[0] eq 'ichno' )
		{
		    push @filters, "v.is_trace";
		    $tables->{v} = 1;
		}
		
		else
		{
		    push @filters, "t.orig_no = -1";
		    die "400 bad value '$keys[0]' for option 'pres'\n";
		}
	    }
	    
	    elsif ( @keys == 2 )
	    {
		if ( $pres{form} && $pres{ichno} )
		{
		    push @filters, "(v.is_form or v.is_trace)";
		}
		
		elsif ( $pres{form} && $pres{regular} )
		{
		    push @filters, "(v.is_form or not(v.is_trace))";
		}
		
		elsif ( $pres{ichno} && $pres{regular} )
		{
		    push @filters, "(v.is_trace or not(v.is_form))";
		}
		
		else
		{
		    croak "bad value '$keys[0]', '$keys[1]' for option 'pres'\n";
		}
	    }
	    
	    else
	    {
		# No filter to add in this case, since @keys must be at least
		# 3 and so all 3 classes of taxa are selected.
	    }
	}
    }
    
    # Check for parameter 'extant'
    
    my $extant = $request->clean_param('extant');
	
    if ( defined $extant && $extant ne '' )
    {
	$tables->{v} = 1;
	$tables->{o} = 1;
	push @filters, ($extant ? "v.is_extant = 1" : "v.is_extant = 0");
    }
    
    # Check for parameter 'cc', which selects countries, ocean basins, and/or continents
    
    my @ccs = $request->clean_param_list('cc');
    push @ccs, $request->clean_param_list('continent');
    
    # [Changed by Claude under the guidance of Michael McClennen: a summary also selects
    # by the country of each collection. It selected the bins that overlap the country,
    # through the table 'bl', and counted all of the collections in them, so that
    # cc=FR also counted those in Spain, Switzerland, and so on.]
    
    if ( @ccs )
    {
	my $countrytable = 'c';
	$tables->{c} = 1;
	
	if ( $ccs[0] eq '_' )
	{
	    push @filters, "$countrytable.cc = 'xx'";
	}
	
	else
	{
	    my (@cc2, @cc3, @cc2x, $invert);
	    
	    if ( $ccs[0] =~ qr{ ^ ! (.*) }xs )
	    {
		$ccs[0] = $1;
		$invert = 1;
	    }
	    
	    foreach my $value (@ccs)
	    {
		next unless $value;
		
	    	if ( $value =~ qr{ ^ \^ (\w\w) }xs )
	    	{
		    push @cc2x, $1;
	    	}
		
		elsif ( $value =~ qr{ ^ \w\w $ }xs )
		{
		    push @cc2, $value;
		}
		
		elsif ( $value =~ qr{ ^ \w\w\w $ }xs )
		{
		    push @cc3, $value;
		}
		
		else
		{
		    $request->add_warning("bad value '$value' for parameter 'cc'");
		}
	    }
	    
	    my (@cc_filters, @disjoint_filters, $disjunction);
	    
	    if ( @cc2 )
	    {
	    	push @disjoint_filters, "$countrytable.cc in ('" . join("','", @cc2) . "')";
		$tables->{c} = 1;
	    }
	    
	    if ( @cc3 )
	    {
	    	push @disjoint_filters, "$countrytable.continent in ('" . join("','", @cc3) . "')";
		
		if ( any { $_ eq 'EUR' } @cc3 and ! any { $_ eq 'ASI' } @cc3 )
		{
		    push @cc_filters, "if($countrytable.cc = 'RU', $countrytable.lng < 50, 1)";
		}
		
		if ( any { $_ eq 'ASI' } @cc3 and ! any { $_ eq 'EUR' } @cc3 )
		{
		    push @disjoint_filters, "$countrytable.cc = 'RU' and $countrytable.lng >= 50";
		}
	    }
	    
	    if ( @disjoint_filters > 1 )
	    {
		push @cc_filters, '(' . join(' or ', @disjoint_filters) . ')';
	    }
	    
	    elsif ( @disjoint_filters == 1 )
	    {
		push @cc_filters, $disjoint_filters[0];
	    }
	    
	    if ( @cc2x )
	    {
	     	push @cc_filters, "$countrytable.cc not in ('" . join("','", @cc2x) . "')";
	    }
	    
	    if ( $invert )
	    {
		push @filters, 'not( ' . join(' and ', @cc_filters) . ')';
	    }
	    
	    else
	    {
		push @filters, @cc_filters;
	    }
	}
    }
    
    # Check for parameter 'country'

    my @countries = $request->clean_param_list('country_name');
    
    if ( @countries )
    {
	# Construct a quoted list using the parameter values, and add warnings for each value that
	# does not appear in the database. Separate out values with wildcards.
	
	my $country_clause = $request->verify_coll_param($dbh, 'country_name',
							 \@countries, 'country');

	if ( $country_clause )
	{
	    push @filters, $country_clause;
	}

	$tables->{c} = 1;
	$tables->{cc} = 1;
	$tables->{non_summary} = 1;
    }
    
    # Check for parameter 'state'
    
    my @states = $request->clean_param_list('state');
    
    if ( @states )
    {
	# Construct a quoted list using the parameter values, and add warnings for each value that
	# does not appear in the database.
	
	my $state_clause = $request->verify_coll_param($dbh, 'state', \@states, 'state');

	if ( $state_clause )
	{
	    push @filters, $state_clause;
	}

	$tables->{c} = 1;
	$tables->{cc} = 1;
	$tables->{non_summary} = 1;
    }
    
    # Check for parameter 'county'
    
    my @counties = $request->clean_param_list('county');
    
    if ( @counties )
    {
	# Construct a quoted list using the parameter values.
	
	my $county_clause = $request->verify_coll_param($dbh, 'county', \@counties, 'county');

	if ( $county_clause )
	{
	    push @filters, $county_clause;
	}
	
	$tables->{c} = 1;
	$tables->{cc} = 1;
	$tables->{non_summary} = 1;
    }
    
    # Check for parameters 'ms_column' and 'ms_unit'
    
    if ( my @ms_columns = $request->clean_param_list('ms_column') )
    {
	my $invert = '';
	
	if ( $ms_columns[0] =~ /^!(.*)/ )
	{
	    $invert = ' not';
	    $ms_columns[0] = $1;
	}
	
	$tables->{msu} = 1;
	
	my $column_list = join("','", @ms_columns);
	
	push @filters, "msu.col_id$invert in ('$column_list')";
    }
    
    if ( my @ms_units = $request->clean_param_list('ms_unit') )
    {
	my $invert = '';
	
	if ( $ms_units[0] =~ /^!(.*)/ )
	{
	    $invert = ' not';
	    $ms_units[0] = $1;
	}
	
	$tables->{msu} = 1;
	
	my $unit_list = join("','", @ms_units);
	
	push @filters, "msu.unit_id$invert in ('$unit_list')";
    }
    
    # Check for parameters 'lngmin', 'lngmax', 'latmin', 'latmax', 'loc',
    
    my $x1 = $request->clean_param('lngmin');
    my $x2 = $request->clean_param('lngmax');
    my $y1 = $request->clean_param('latmin');
    my $y2 = $request->clean_param('latmax');
    
    # If longitude bounds were specified, create a bounding box using them.
    
    if ( $x1 ne '' && $x2 ne '' && ! ( $x1 == -180 && $x2 == 180 ) )
    {
	# If no latitude bounds were specified, set them to -90, 90.
	
	$y1 = -90.0 unless defined $y1 && $y1 ne '';
	$y2 = 90.0 unless defined $y2 && $y2 ne '';

	# Set center_y, for use in calculating collection distances.
	
	$request->{my_center_y} = ($y1 + $y2) / 2;
	
	# If the longitude coordinates do not fall between -180 and 180,
	# adjust them so that they do.
	
	if ( $x1 < -180.0 )
	{
	    $x1 = $x1 + ( POSIX::floor( (180.0 - $x1) / 360.0) * 360.0);
	}
	
	if ( $x2 < -180.0 )
	{
	    $x2 = $x2 + ( POSIX::floor( (180.0 - $x2) / 360.0) * 360.0);
	}
	
	if ( $x1 > 180.0 )
	{
	    $x1 = $x1 - ( POSIX::floor( ($x1 + 180.0) / 360.0 ) * 360.0);
	}
	
	if ( $x2 > 180.0 )
	{
	    $x2 = $x2 - ( POSIX::floor( ($x2 + 180.0) / 360.0 ) * 360.0);
	}
	
	# If $x1 < $x2, then we query on a single bounding box defined by
	# those coordinates.
	
	if ( $x1 <= $x2 )
	{
	    $request->add_warning("The values of 'lngmin' and 'lngmax' are equal, " .
				  "so only records with that exact longitude will be selected")
		if $x1 == $x2;
	    
	    my $polygon = "'POLYGON(($x1 $y1,$x2 $y1,$x2 $y2,$x1 $y2,$x1 $y1))'";
	    push @filters, "st_contains(geomfromtext($polygon), $mt.loc)";

	    # Set center_x as well.

	    $request->{my_center_x} = ($x1 + $x2) / 2;
	}
	
	# Otherwise, our bounding box crosses the antimeridian and so must be
	# split in two.  The latitude bounds must always be between -90 and
	# 90, regardless.
	
	else
	{
	    my $polygon = "'MULTIPOLYGON((($x1 $y1,180.0 $y1,180.0 $y2,$x1 $y2,$x1 $y1))," .
					"((-180.0 $y1,$x2 $y1,$x2 $y2,-180.0 $y2,-180.0 $y1)))'";
	    push @filters, "st_contains(geomfromtext($polygon), $mt.loc)";

	    if ( $x1 + $x2 > 0 )
	    {
		$request->{my_center_x} = ($x1 + $x2) / 2 - 180;
	    }
	    
	    else
	    {
		$request->{my_center_x} = ($x1 + $x2) / 2 + 180;
	    }
	}
	
	$tables->{use_local} = 1;
    }
    
    # If only latitude bounds were specified then create a bounding box
    # with longitude ranging from -180 to 180.
    
    elsif ( ($y1 ne '' || $y2 ne '') && ! ( $y1 == -90 && $y2 == 90 ) )
    {
	# If one of the bounds was not specified, set it to -90 or 90.
	
	$y1 = -90.0 unless defined $y1 && $y1 ne '';
	$y2 = 90.0 unless defined $y2 && $y2 ne '';
	
	my $polygon = "'POLYGON((-180.0 $y1,180.0 $y1,180.0 $y2,-180.0 $y2,-180.0 $y1))'";
	push @filters, "st_contains(geomfromtext($polygon), $mt.loc)";
	
	$tables->{use_local} = 1;
	$tables->{c} = 1;
	
	# Set center_x and center_y, if the specified range is centered on one
	# of the poles. Otherwise ignore it.
	
	if ( $y2 == 90.0 )
	{
	    $request->{my_center_x} = 0.0;
	    $request->{my_center_y} = 90.0;
	}

	elsif ( $y1 == -90.0 )
	{
	    $request->{my_center_x} = 0.0;
	    $request->{my_center_y} = -90.0;
	}
    }
    
    # If the latitude bounds are such as to select no records, then add a warning.
    
    if ( defined $y1 && defined $y2 && $y1 >= 90.0 && $y2 >= 90.0 )
    {
	$request->add_warning("The latitude bounds lie beyond +90 degrees, so no records will be selected");
    }
    
    elsif ( defined $y2 && defined $y2 && $y1 <= -90.0 && $y2 <= -90.0 )
    {
	$request->add_warning("The latitude bounds lie beyond -90 degrees, so no records will be selected");
    }
    
    # If 'loc' was specified, use that geometry.
    
    if ( my $loc = $request->clean_param('loc') )
    {
	die $request->exception(400, "the value of 'loc' must be no more than 5000 characters")
	    if length($loc) > 5000;
	die $request->exception(400, "the value of 'loc' must be a geometry in WKT format")
	    unless $loc =~ /^[a-zA-Z]+\s*[(]/;
	my $quoted = $dbh->quote($loc);
	push @filters, "st_contains(geomfromtext($quoted), $mt.loc)";
    }
    
    # Check for the parameter 'plate'. If it has a value, select only occurrence or
    # collection records that are located on the specified plate(s). If 'pgm' is also
    # specified, use the plate identifiers from the first specified model. Otherwise, use
    # the default model.
    
    my @plate_param = $request->clean_param_list('plate');
    my @pgm_param = $request->clean_param_list('pgm');
    
    if ( @plate_param )
    {
	my $exclude;
	my $model = $PCOORD_DEFAULT;
	
	# If 'pgm' was specified, use the first value.
	
	if ( @pgm_param )
	{
	    $model = $pgm_param[0];
	}
	
	# If the first value starts with '!' then the specified plate numbers are excluded
	# rather than included.
	
	if ( $plate_param[0] =~ qr{ ^ \s* ! \s* (.*) }xs )
	{
	    $exclude = 1;
	    $plate_param[0] = $1;
	}
	
	# If the first value starts with 'S' use the Scotese model if available.
	
	if ( $plate_param[0] =~ qr{ ^ \s* S (.*) }xsi )
	{
	    $plate_param[0] = $1;
	    
	    if ( $PCOORD_ALIAS{scotese} )
	    {
		$model = 'scotese';
	    }
	    
	    else
	    {
		die "400 the Scotese model is no longer available";
	    }
	}
	
	# If it starts with 'G', use the gplates model if available.
	
	elsif ( $plate_param[0] =~ qr{ ^ \s* G (.*) }xsi )
	{
	    $plate_param[0] = $1;
	    
	    if ( $PCOORD_ALIAS{gplates} )
	    {
		$model = 'gplates';
	    }
	    
	    else
	    {
		die "400 the GPlates model is no longer available";
	    }
	}
	
	my @plate_ids;
	
	foreach my $id ( @plate_param )
	{
	    next unless defined $id && $id ne '';
	    
	    if ( $id =~ qr{ ^ [0-9]+ $ }xs )
	    {
		push @plate_ids, "'$id'";
	    }
	    
	    else
	    {
		$request->add_warning("bad value '$id' for 'plate': must be a positive integer");
	    }
	}
	
	my $not = $exclude ? 'not ' : '';
	
	unless (@plate_ids)
	{
	    push @plate_ids, -1;
	    $not = '';
	}
	
	my $plate_list = join(',', @plate_ids);
	
	push @filters, "pc1.plate_no ${not}in ($plate_list)";
	
	$request->{my_plate_model} = $model;
	
	$tables->{pc} = [1, $model, 'mid'];
	
	$tables->{non_summary} = 1;
    }
    
    # Check for parameter 'has_age'
    
    my %has_age = map { $_ => 1 } $request->clean_param_list('has_age');
    
    if ( %has_age )
    {
	my @age_filters;
	
	push @age_filters, 'cc.direct_ma is not null' if $has_age{direct} || $has_age{any};
	push @age_filters, 'cc.max_ma is not null' if $has_age{max} || $has_age{any};
	push @age_filters, 'cc.min_ma is not null' if $has_age{min} || $has_age{any};
	
	if ( @age_filters == 1 )
	{
	    push @filters, @age_filters;
	    $tables->{c} = 1;
	    $tables->{cc} = 1;
	}
	
	elsif ( @age_filters )
	{
	    push @filters, '(' . join(' or ', @age_filters) . ')';
	    $tables->{c} = 1;
	    $tables->{cc} = 1;
	}
    }
    
    # Check for parameter 'lithology'
    
    my @lithology = $request->clean_param_list('lithology');
    
    my (%lith_values, %exlith_values, %lt_values, $lith_invert, $lith_unknown);
    
    if ( @lithology && $lithology[0] =~ qr{ ^ ! (.*) }xs )
    {
	$lithology[0] = $1;
	$lith_invert = 1;
    }
    
    foreach my $lith ( @lithology )
    {
	# First parse out the exclusion symbol ^ and quote marks, and note whether they were
	# present. Skip any value that is empty after this point.
	
	my $lith_exclude;
	my $lith_quoted;
	
	if ( $lith =~ qr{ ^ \^ \s* (.*) }xs )
	{
	    $lith = $1;
	    $lith_exclude = 1;
	}
	
	if ( $lith =~ qr{ ^ " (.*) " $ }xs )
	{
	    $lith = $1;
	    $lith_quoted = 1;
	}
	
	next unless $lith;
	
	$lith = lc $lith;
	
	if ( $lith eq 'unknown' )
	{
	    $lith_unknown = $lith_exclude ? 'exclude' : 'include';
	}
	
	elsif ( $LITHTYPE_VALUE{$lith} && ! $lith_quoted )
	{
	    if ( $lith_exclude )
	    {
		$request->add_warning("parameter 'lithology': you cannot exclude lithology types, only lithologies");
	    }
	    
	    else
	    {
		$lt_values{$lith} = 1;
	    }
	}
	
	elsif ( $LITH_VALUE{$lith} )
	{
	    if ( $lith_exclude )
	    {
		$exlith_values{$lith} = 1;
		delete $lith_values{$lith};
	    }
	    
	    else
	    {
		$lith_values{$lith} = 1;
	    }
	}
	
	else
	{
	    $request->add_warning("there are no records with lithology or lithology type '$lith' in the database");
	}
    }
    
    my $type_string = join(q{','}, keys %lt_values);
    my $lith_string = join(q{','}, map { $LITH_QUOTED{$_} ? "\"$_\"" : $_ } keys %lith_values);
    my $exlith_string = join(q{','}, map { $LITH_QUOTED{$_} ? "\"$_\"" : $_ } keys %exlith_values);
    
    if ( $type_string || $lith_string || $exlith_string || $lith_unknown )
    {
	$tables->{cl} = 1;
	
	my (@include, @lith_filters);
	
	if ( $type_string )
	{
	    push @include, "cl.lith_type in ('$type_string')";
	}
	
	if ( $lith_string )
	{
	    push @include, "cl.lithology in ('$lith_string')";
	}
	
	if ( $lith_unknown && $lith_unknown eq 'include' )
	{
	    push @include, "cl.lithology is null";
	}
	
	if ( @include > 1 )
	{
	    my $include = join(' or ', @include);
	    push @lith_filters, "($include)";
	}
	
	elsif ( @include )
	{
	    push @lith_filters, @include;
	}
	
	elsif ( $lith_unknown && $lith_unknown eq 'exclude' )
	{
	    push @lith_filters, "cl.lithology is not null";
	}
	
	if ( $exlith_string )
	{
	    push @lith_filters, "cl.lithology not in ('$exlith_string')";
	}
	
	if ( $lith_invert )
	{
	    my $filter_string = @lith_filters > 1 ? join(' and ', @lith_filters) : $lith_filters[0];
	    
	    if ( $lith_unknown )
	    {
		push @filters, "not($filter_string)";
	    }
	    
	    else
	    {
		push @filters, "(not($filter_string) or cl.lithology is null)";
	    }
	}
	
	else
	{
	    push @filters, @lith_filters;
	}
    }
    
    # Check for parameter 'envtype'
    
    my @envtype = $request->clean_param_list('envtype');
    
    my (%env_values, %exc_values, $et_invert, $et_unknown, $et_good);
    
    if ( @envtype && $envtype[0] =~ qr{ ^ ! (.*) }xs )
    {
	$envtype[0] = $1;
	$et_invert = 1;
    }
    
    foreach my $e ( @envtype )
    {
	my $et_exclude;
	
	$e = lc $e;
	
	if ( $e =~ qr{ ^ \^ \s* (.*) }xs )
	{
	    $e = $1;
	    $et_exclude = 1;
	}
	
	next unless $e;
	
	if ( $ETVALUE{$e} )
	{
	    foreach my $k ( keys %{$ETVALUE{$e}} )
	    {
		if ( $et_exclude ) {
		    delete $env_values{$k};
		} else {
		    $env_values{$k} = 1;
		}
	    }
	}

	elsif ( $PB2::ConfigData::ENV_VALUE{$e} )
	{
	    if ( $et_exclude ) {
		delete $env_values{$e};
	    } else {
		$env_values{$e} = 1;
	    }
	}
	
	elsif ( $e eq 'unknown' )
	{
	    if ( $et_exclude ) {
		delete $env_values{''};
	    } else {
		$env_values{''} = 1;
	    }
	    $et_unknown = not $et_exclude;
	}
	
	elsif ( $e ne '_' )
	{
	    $request->add_warning("bad value '$e' for parameter 'envtype'");
	}
    }
    
    # If we ended up with at last one environment value, then construct a
    # filter expression.
    
    if ( %env_values )
    {   
	my $env_list = "'" . join("','", keys %env_values) . "'";
	
	if ( $et_invert && $et_unknown )
	{
	    push @filters, "cc.environment not in ($env_list)";
	    $tables->{cc} = 1;
	}
	
	elsif ( $et_invert )
	{
	    push @filters, "(cc.environment not in ($env_list) or cc.environment is null)";
	    $tables->{cc} = 1;
	}
	
	elsif ( $et_unknown )
	{
	    push @filters, "(cc.environment in ($env_list) or cc.environment is null)";
	    $tables->{cc} = 1;
	}
	
	else
	{
	    push @filters, "cc.environment in ($env_list)";
	    $tables->{cc} = 1;
	}
	
	# $tables->{cc} = 1;
    }
    
    # Otherwise, if a parameter value was specified but the list is empty,
    # then add a filter that will ensure an empty selection.
    
    elsif ( @envtype )
    {
	push @filters, "c.collection_no = -1";
    }
    
    # Check for parameters 'p_lngmin', 'p_lngmax', 'p_latmin', 'p_latmax', 'p_loc',
    
    # my $px1 = $request->clean_param('lngmin');
    # my $px2 = $request->clean_param('lngmax');
    # my $py1 = $request->clean_param('latmin');
    # my $py2 = $request->clean_param('latmax');
    
    # if ( defined $px1 && defined $px2 )
    # {
    # 	$py1 //= -90.0;
    # 	$py2 //= 90.0;
	
    # 	# If the longitude coordinates do not fall between -180 and 180, adjust
    # 	# them so that they do.
	
    # 	if ( $px1 < -180.0 )
    # 	{
    # 	    $px1 = $px1 + ( POSIX::floor( (180.0 - $px1) / 360.0) * 360.0);
    # 	}
	
    # 	if ( $px2 < -180.0 )
    # 	{
    # 	    $px2 = $px2 + ( POSIX::floor( (180.0 - $px2) / 360.0) * 360.0);
    # 	}
	
    # 	if ( $px1 > 180.0 )
    # 	{
    # 	    $px1 = $px1 - ( POSIX::floor( ($px1 + 180.0) / 360.0 ) * 360.0);
    # 	}
	
    # 	if ( $px2 > 180.0 )
    # 	{
    # 	    $px2 = $px2 - ( POSIX::floor( ($px2 + 180.0) / 360.0 ) * 360.0);
    # 	}
	
    # 	# If $px1 < $px2, then we query on a single bounding box defined by
    # 	# those coordinates.
	
    # 	if ( $px1 < $px2 )
    # 	{
    # 	    my $polygon = "'POLYGON(($px1 $py1,$px2 $py1,$px2 $py2,$px1 $py2,$px1 $py1))'";
    # 	    push @filters, "contains(geomfromtext($polygon), pc.early_loc)";
    # 	}
	
    # 	# Otherwise, our bounding box crosses the antimeridian and so must be
    # 	# split in two.  The latitude bounds must always be between -90 and
    # 	# 90, regardless.
	
    # 	else
    # 	{
    # 	    my $polygon = "'MULTIPOLYGON((($px1 $py1,180.0 $py1,180.0 $py2,$px1 $py2,$px1 $py1))," .
    # 					"((-180.0 $py1,$px2 $py1,$px2 $py2,-180.0 $py2,-180.0 $py1)))'";
    # 	    push @filters, "contains(geomfromtext($polygon), $mt.loc)";
    # 	}
    # }
    
    # elsif ( defined $py1 || defined $py2 )
    # {
    # 	$py1 //= -90;
    # 	$py2 //= 90;
	
    # 	my $polygon = "'POLYGON((-180.0 $py1,180.0 $py1,180.0 $py2,-180.0 $py2,-180.0 $py1))'";
    # 	push @filters, "contains(geomfromtext($polygon), $mt.loc)";
    # }
    
    # if ( $request->{clean_params}{loc} )
    # {
    # 	push @filters, "contains(geomfromtext($request->{clean_params}{loc}), $mt.loc)";
    # }
    
    # Check for parameters 'formation', 'stratgroup', 'member'
    
    # [Changed by Claude under the guidance of Michael McClennen: in each name, the
    # characters that have a meaning in a regular expression are escaped, so that they
    # match themselves. A name such as 'Hell(' got a 500 response.]
    
    if ( my @formations = $request->clean_param_list('formation') )
    {
	foreach my $f (@formations)
	{
	    $f =~ s/([\\.^\$|?*+()\[\]{}])/\\$1/g;
	    $f =~ s/%/.*/g;
	    $f =~ s/_/./g;
	}
	my $pattern = '^(' . join('|', @formations) . ')$';
	my $quoted = $dbh->quote($pattern);
	push @filters, "cc.formation rlike $quoted";
	$tables->{cc} = 1;
	$tables->{non_summary} = 1;
    }
    
    if ( my @stratgroups = $request->clean_param_list('stratgroup') )
    {
	foreach my $f (@stratgroups)
	{
	    $f =~ s/([\\.^\$|?*+()\[\]{}])/\\$1/g;
	    $f =~ s/%/.*/g;
	    $f =~ s/_/./g;
	}
	my $pattern = '^(' . join('|', @stratgroups) . ')$';
	my $quoted = $dbh->quote($pattern);
	push @filters, "cc.geological_group rlike $quoted";
	$tables->{cc} = 1;
	$tables->{non_summary} = 1;
    }
    
    if ( my @members = $request->clean_param_list('member') )
    {
	foreach my $f (@members)
	{
	    $f =~ s/([\\.^\$|?*+()\[\]{}])/\\$1/g;
	    $f =~ s/%/.*/g;
	    $f =~ s/_/./g;
	}
	my $pattern = '^(' . join('|', @members) . ')$';
	my $quoted = $dbh->quote($pattern);
	push @filters, "cc.member rlike $quoted";
	$tables->{cc} = 1;
	$tables->{non_summary} = 1;
    }
    
    # Check for parameter 'strat'. [Changed by Claude under the guidance of Michael
    # McClennen: names of different ranks are combined with 'and'.]
    
    if ( my @strata = $request->clean_param_list('strat') )
    {
	push @filters, $request->generate_stratname_filter('cs', \@strata, undef, 'strat', 'and');
	$tables->{cs} = 1;
	$tables->{c} = 1;
	$tables->{non_summary} = 1;
    }
    
    # Now we need to figure out if the 'c' table is needed.

    if ( $tables->{t} || $tables->{tf} || $tables->{v} )
    {
	$tables->{o} = 1 unless $op eq 'prevalence' || $op eq 'quickdiv';
    }

    if ( $tables->{cc} )
    {
	$tables->{c} = 1;
    }
    
    # Check for interval parameters. If no time rule is specified, it defaults to 'major'.
    
    my $time_rule = $request->clean_param('timerule') || 'major';
    
    my ($early_age, $late_age, $early_interval_no, $late_interval_no) = 
	$request->process_interval_params;
    
    # If this is a summary or prevalence operation, add a clause to select the interval_no
    # in the bin table. If no age bounds were given, select interval_no = 0.
    
    # [Changed by Claude under the guidance of Michael McClennen: the bins of an interval
    # hold the collections selected by the rule 'major' for that single interval. For
    # any other time rule, a range of intervals, or age bounds that are not those of an
    # interval, the bins covering all time are selected and the collection ages are
    # filtered below. Otherwise the time rule was ignored, a range counted only its
    # first interval, and 'max_ma' and 'min_ma' were ignored entirely.]
    
    if ( $mt eq 's' )
    {
	my $single_interval = $early_interval_no &&
	    ( ! $late_interval_no || $late_interval_no == $early_interval_no );
	
	if ( ($early_age || $late_age) && ! ( $time_rule eq 'major' && $single_interval ) )
	{
	    push @filters, "s.interval_no = 0";
	    $tables->{c} = 1;
	}
	
	else
	{
	    my $selected = $early_interval_no || '0';
	    
	    push @filters, "s.interval_no = $selected";
	}
    }
    
    # if ( ( $op eq 'summary' || $op eq 'prevalence' ) &&
    # 	 ( $time_rule eq 'major' ) && $mt ne 'c' && 
    # 	 ( ! $tables->{c} ) && 
    # 	 ( ! $early_interval_no && ! $early_age && ! $late_age ) )
    # {
    # 	push @filters, "s.interval_no = 0";
    # }
    
    # # If this is a summary or prevalence operation using the 'major' time rule and covering a
    # # single interval, then we can just query on the appropriate interval_no.
    
    # elsif ( ( $op eq 'summary' || $op eq 'prevalence' ) &&
    # 	    ( $time_rule eq 'major' ) &&
    # 	    ( ! $tables->{c} ) && 
    # 	    ( $early_interval_no && ( ! $late_interval_no || $early_interval_no == $late_interval_no ) ) )
    # {
    # 	push @filters, "s.interval_no = $early_interval_no";
    # }
    
    # If the time_rule is 'defined', select collections which are defined using
    # the specified intervals.

    if ( $time_rule eq 'defined' && $early_interval_no )
    {
	if ( $late_interval_no )
	{
	    push @filters, "c.early_int_no = '$early_interval_no'";
	    push @filters, "c.late_int_no = '$late_interval_no'";
	}

	else
	{
	    push @filters, "(c.early_int_no = '$early_interval_no' or c.late_int_no = '$late_interval_no')";
	}
    }
    
    # Otherwise, if age bounds were given we need to join to the collection
    # table and filter on actual collection ages. But skip this if the operation
    # is 'quickdiv', because the quickdiv code will add its own interval filter.
    
    elsif ( ($early_age || $late_age) && ($mt ne 's' || $tables->{c} || $tables->{o})
	    && $op ne 'quickdiv' )
    {
	$tables->{non_summary} = 1;
	
	$request->{early_age} = $early_age;
	$request->{late_age} = $late_age;
	
	my $table = ($mt eq 'c' || $tables->{c}) ? 'c' : 'o';
	
	if ( $time_rule eq 'contain' )
	{
	    if ( defined $late_age and $late_age > 0 )
	    {
		push @filters, "$table.late_age >= $late_age";
	    }

	    if ( defined $early_age and $early_age > 0 )
	    {
		push @filters, "$table.early_age <= $early_age";
	    }
	}

	elsif ( $time_rule eq 'overlap' )
	{
	    if ( defined $late_age and $late_age > 0 )
	    {
		push @filters, "$table.early_age > $late_age";
	    }

	    if ( defined $early_age and $early_age > 0 )
	    {
		push @filters, "$table.late_age < $early_age";
	    }
	}

	elsif ( $time_rule eq 'major' )
	{
	    my $ea = $early_age ? $early_age + 0 : 5000;
	    my $la = $late_age ? $late_age + 0 : 0;

	    push @filters, "if($table.late_age >= $la,
		    if($table.early_age <= $ea, $table.early_age - $table.late_age, $ea - $table.late_age),
		    if($table.early_age > $ea, $ea - $la, $table.early_age - $la)) / ($table.early_age - $table.late_age) >= 0.5"
	}

	else # $time_rule eq 'buffer'
	{
	    my $early_buffer = $request->clean_param('timebuffer');
	    my $late_buffer = $request->clean_param('latebuffer');
	    
	    my ($early_bound, $late_bound);
	    
	    if ( $early_age )
	    {
		unless ( $early_buffer )
		{
		    $early_buffer = $early_age > 66 ? 12 : 5;
		}

		$early_bound = $early_age + $early_buffer;
	    }

	    if ( $late_age )
	    {
		$late_buffer ||= $early_buffer;
		
		unless ( $late_buffer )
		{
		    $late_buffer = $late_age > 66 ? 12 : 5;
		}

		$late_bound = $late_age - $late_buffer;
		$late_bound = 0 if $late_bound < 0;
	    }
	    
	    if ( defined $late_age and defined $early_age and 
		 defined $late_bound and defined $early_bound )
	    {
		push @filters, "$table.early_age <= $early_bound and $table.late_age >= $late_bound";
		push @filters, "($table.early_age < $early_bound or $table.late_age > $late_bound)";
		push @filters, "$table.early_age > $late_age";
		push @filters, "$table.late_age < $early_age";
	    }

	    else
	    {
		if ( defined $late_age and defined $late_bound )
		{
		    push @filters, "$table.late_age >= $late_bound and $table.early_age > $late_age";
		}

		if ( defined $early_age and defined $early_bound )
		{
		    push @filters, "$table.early_age <= $early_bound and $table.late_age < $early_age";
		}
	    }
	}
    }
    
    # Check for parameter 'published'.
    
    if ( $request->param_given('published') && ! $options->{no_published} )
    {
	my $published = $request->clean_param('published');
	
	if ( $published )
	{
	    push @filters, "(r.publication_type <> 'unpublished' or r.publication_type is null)";
	}
	
	else
	{
	    push @filters, "r.publication_type = 'unpublished'";
	}
	
	# The filter needs the table 'refs', which is not in the summary tables.
	# [Added by Claude under the guidance of Michael McClennen: without it,
	# occs/taxa, occs/diversity, and colls/summary got a 500 response, and
	# occs/quickdiv ignored the parameter.]
	
	$tables->{r} = 1;
	$tables->{non_summary} = 1;
    }
    
    # Check for parameter 'metadata'.

    if ( my @metadata_filters = $request->clean_param_list('metadata') )
    {
	# Make sure that the 'collections' table is included in the query.
	
	$tables->{cc} = 1;
	$tables->{c} = 1;
	
	# Add the specified filters.
	
	foreach my $f ( @metadata_filters )
	{
	    if ( $f =~ /^(\w+)\s*(!?)(:|~)\s*(\S.*)$/ )
	    {
		my $field = $1;
		my $not = ($2 ? 'not ' : '');
		
		# [Changed by Claude under the guidance of Michael McClennen: a negated
		# filter also selects the collections in which the field is empty. They
		# were left out, so that 'field:x' and 'field!:x' together did not select
		# every collection.]
		
		my $null = $not ? "cc.$field is null or " : '';
		
		if ( $3 eq ':' )
		{
		    my $qpattern = $dbh->quote("%$4%");
		    push @filters, "(${null}cc.$field ${not}like $qpattern)";
		}

		else
		{
		    my $qpattern = $dbh->quote($4);
		    push @filters, "(${null}cc.$field ${not}rlike $qpattern)";
		}
	    }
	    
	    else
	    {
		die "400 Bad metadata filter";
	    }
	}
    }
    
    # Return the list
    
    return @filters;
}


sub verify_coll_param {

    my ($request, $dbh, $api_field, $values_ref, $db_field) = @_;
    
    $db_field ||= $api_field;
    
    # Look for an ! flag at the beginning, signalling that the user wants to invert this
    # filter.

    my $invert = '';
    
    if ( $values_ref->[0] =~ qr{ ^ ! (.*) }xs )
    {
	$values_ref->[0] = $1;
	$invert = 'not ';
    }
    
    # Construct a list of quoted values without wildcards, and another list of
    # quoted values with wildcards.
    
    my (@direct_list, @direct_unquoted, @wildcard_list, @clauses);
    
    foreach my $v ( @$values_ref )
    {
	if ( $v =~ /[%_]/ )
	{
	    push @wildcard_list, $dbh->quote($v);
	}

	else
	{
	    push @direct_unquoted, $v;
	    push @direct_list, $dbh->quote($v);
	}
    }
    
    # Now verify that these non-wildcard values actually appear in the database, and
    # add warnings for those which do not.
    
    if ( @direct_list )
    {
	my $direct_values = join(',', @direct_list);
	
	my $sql = "
	SELECT distinct $db_field FROM $TABLE{COLLECTION_DATA}
	WHERE $db_field in ($direct_values)";
	
	print STDERR "$sql\n\n" if $request->debug;
	
	my $result = $dbh->selectcol_arrayref($sql);
	
	my %verified;
	my @bad;
	
	if ( ref $result eq 'ARRAY' )
	{
	    %verified = map { lc $_ => 1 } @$result;
	}
	
	foreach my $v ( @direct_unquoted )
	{
	    push @bad, $v unless $verified{lc $v};
	}
	
	if ( @bad )
	{
	    my $bad_list = join(", ", @bad);
	    
	    if ( @bad == 1 )
	    {
		$request->add_warning("Field '$api_field': the value '$bad_list' was not found in the database");
	    }
	    
	    else
	    {
		$request->add_warning("Field '$api_field': the values '$bad_list' were not found in the database");
	    }
	}
	
	push @clauses, "cc.$db_field ${invert}in ($direct_values)";
    }
    
    if ( @wildcard_list )
    {
	foreach my $v ( @wildcard_list )
	{
	    push @clauses, "cc.$db_field ${invert}like $v";
	}
    }
    
    if ( @clauses > 1 )
    {
	my $op = ($invert ? ' and ' : ' or ');
	
	return '(' . join($op, @clauses) . ')';
    }
    
    else
    {
	return $clauses[0];
    }
}
	


# adjustCoordinates ( fields_ref )
# 
# Alter the output coordinate fields to match the longitude/latitude bounds.

sub adjustCoordinates {

    my ($request, $fields_ref) = @_;
    
    my $x1 = $request->clean_param('lngmin');
    my $x2 = $request->clean_param('lngmax');
    
    return unless $x1 || $x2;
    
    # Adjust the output coordinates to fall within the range indicated by the
    # input parameters.
    
    my $x1_offset = 0;
    my $x2_offset = 0;
    
    if ( $x1 < -180.0 )
    {
	$x1_offset = -1 * POSIX::floor( (180.0 - $x1) / 360.0) * 360.0;
    }
    
    elsif ( $x1 > 180.0 )
    {
	$x1_offset = POSIX::floor( ($x1 + 180.0) / 360.0 ) * 360.0;
    }
    
    if ( $x2 < -180.0 )
    {
	$x2_offset = -1 * POSIX::floor( (180.0 - $x2) / 360.0) * 360.0;
    }
    
    elsif ( $x2 > 180.0 )
    {
	$x2_offset = POSIX::floor( ($x2 + 180.0) / 360.0 ) * 360.0;
    }
    
    # Now make sure we have an actual expression.
    
    $x1_offset = "+$x1_offset" unless $x1_offset < 0;
    $x2_offset = "+$x2_offset" unless $x2_offset < 0;
    
    # If the longitude bounds do not cross the antimeridian, we just need to
    # add the specified offset.
    
    if ( $x1_offset == $x2_offset )
    {
	$$fields_ref =~ s/([a-z]\.lng)/$1$x1_offset as lng/;
    }
    
    # Otherwise, we have to use one offset for positive coords and the other
    # for negative ones.
    
    else
    {
	$$fields_ref =~ s/([a-z]\.lng)/if($1<0,$1$x2_offset,$1$x1_offset) as lng/;
    }
}


# For the 'prevalence' operation, this one should be tried first.  If the only
# parameters provided are interval and taxon, then we return a simple set of
# filters that will make an easy query.  Otherwise, we return the empty list
# which will result in the full filter routine above being called.

sub generatePrevalenceFilters {

    my ($request, $tables_ref) = @_;
    
    my $dbh = $request->{dbh};
    my $taxonomy = $request->{my_taxonomy} ||= Taxonomy->new($dbh, 'taxon_trees');
    
    # If any 'complicated' parameters were specified, return the empty list.
    
    my $x1 = $request->clean_param('lngmin');
    my $x2 = $request->clean_param('lngmax');
    my $y1 = $request->clean_param('latmin');
    my $y2 = $request->clean_param('latmax');
    
    return () if defined $x1 & $x1 ne '' && $x1 != -180 ||
	defined $x2 && $x2 ne '' && $x2 != 180 ||
	    defined $y1 && $y1 ne '' && $y1 != -90 ||
		defined $y2 && $y2 ne '' && $y2 != 90;
    
    return () if $request->clean_param('clust_id') || $request->clean_param('cc') ||
	$request->clean_param('continent') || $request->clean_param('loc') ||
	    $request->clean_param('plate') || $request->clean_param('formation') ||
		$request->clean_param('stratgroup') || $request->clean_param('member') || 
		    $request->clean_param('max_ma') || $request->clean_param('min_ma');
    
    # Otherwise, we can proceed to construct a filter list.
    
    my @filters;
    
    my $interval_no = $request->clean_param('interval_id');
    my $interval_name = $request->clean_param('interval');
    
    if ( $interval_name )
    {
	my $quoted_name = $dbh->quote($interval_name);
	
	my $sql = "
		SELECT interval_no FROM $TABLE{INTERVAL_DATA}
		WHERE interval_name like $quoted_name";
	
	($interval_no) = $dbh->selectrow_array($sql);
	
	unless ( $interval_no )
	{
	    $request->add_warning("unknown time interval '$interval_name'");
	    $interval_no = -1;
	}
    }
    
    $interval_no ||= 751;
    
    push @filters, "p.interval_no = $interval_no";
    
    my $base_name = $request->clean_param('base_name');
    my @base_nos = $request->clean_param_list('base_id');
    my @exclude_nos = $request->clean_param_list('exclude_id');
    
    my (@taxa, @includes, @excludes);
    
    if ( $base_name )
    {
	@taxa = $taxonomy->resolve_names($base_name, { fields => 'RANGE',
						       debug_mode => $request->debug });
    }
    
    elsif ( @base_nos )
    {
	@taxa = $taxonomy->list_taxa_simple(\@base_nos, { fields => 'RANGE',
							  debug_mode => $request->debug });
    }
    
    if ( @exclude_nos )
    {
	push @taxa, $taxonomy->list_taxa_simple(\@exclude_nos, { fields => 'RANGE', exclude => 1,
								 debug_mode => $request->debug });
    }
    
    # Now add these to the proper list.
    
    foreach my $t (@taxa)
    {
	if ( $t->{exclude} )
	{
	    push @excludes, "t.lft between $t->{lft} and $t->{rgt}";
	}
	
	else
	{
	    push @includes, "t.lft between $t->{lft} and $t->{rgt}";
	}

	$tables_ref->{t_lft} = 1;
    }
    
    if ( @includes )
    {
	push @filters, '(' . join(' or ', @includes) . ')';
    }
    
    if ( @excludes )
    {
	push @filters, 'not (' . join(' or ', @excludes) . ')';
    }
    
    $request->{my_base_taxa} = \@taxa;
    
    return @filters;
}


# selectPaleoModel ( fields_ref, tables_ref )
# 
# Adjust the field list and table hash to select the proper paleocoordinate
# fields according to the parameter 'pgm'.

sub selectPaleoModel {
    
    my ($request, $fields_ref, $tables_ref) = @_;
    
    # Go through each specified paleocoordinate model and selector and construct a list of
    # the necessary fields.  If no models were specified, use the first model listed in
    # the initialization routine as the default.
    
    my @models = $request->clean_param_list('pgm');
    
    unless ( @models )
    {
	@models = $request->{my_plate_model} || $PCOORD_DEFAULT;
    }
    
    my @selectors = $request->clean_param_list('pgs');
    
    @selectors = 'mid' unless @selectors;
    
    my (@fields, @joins, $i, $label);
    
    foreach my $model ( @models )
    {
	$i++;
	
	$label = $i > 1 ? $i : '';
	
	push @fields,
	    "'$model' as paleomodel$label",
	    "pc$i.plate_no as geoplate$label",
	    "pc$i.selector as paleoage$label",
	    "pc$i.paleo_lng as paleolng$label",
	    "pc$i.paleo_lat as paleolat$label";
	    
	    push @joins, $i, $model, $selectors[0];
	
	if ( $selectors[1])
	{
	    push @fields, 
		"pc${i}_b.selector as paleoage${label}_b",
		"pc${i}_b.paleo_lng as paleolng${label}_b",
		"pc${i}_b.paleo_lat as paleolat${label}_b";
	    
	    push @joins, $i . '_b', $model, $selectors[1];
	}
	
	if ( $selectors[2] )
	{
	    push @fields, 
		"pc${i}_c.selector as paleoage${label}_c",
		"pc${i}_c.paleo_lng as paleolng${label}_c",
		"pc${i}_c.paleo_lat as paleolat${label}_c";
	    
	    push @joins, $i . '_c', $model, $selectors[2];
	}
    }
    
    # Substitute this list into the field string.
    
    my $paleofields = join(", ", @fields);
    
    $$fields_ref =~ s/PALEOCOORDS/$paleofields/;
    
    # Add the join list to $tables_ref.
    
    $tables_ref->{pc} = \@joins;
    
    # Delete unnecessary output fields.
    
    foreach my $d (2..4)
    {
	next if $d <= $i;
	
	$request->delete_output_field("paleomodel$d");
	$request->delete_output_field("geoplate$d");
	$request->delete_output_field(qr/^paleoage$d/);
	$request->delete_output_field(qr/^paleolng$d/);
	$request->delete_output_field(qr/^paleolat$d/);
    }
    
    unless ( $selectors[1] )
    {
	$request->delete_output_field(qr/^paleo.*_b$/);
    }
    
    unless ( $selectors[2] )
    {
	$request->delete_output_field(qr/^paleo.*_c$/);
    }
}


# generate_order_clause ( options )
# 
# Return the order clause a list of collections, or the empty string if none was selected.

# [Added by Claude under the guidance of Michael McClennen: other names for the terms
# handled below.]

our (%ORDER_TERM) = ( max_ma => 'earlyage', min_ma => 'lateage', agespread => 'agespan',
		      geogroup => 'stratgroup' );

sub generate_order_clause {
    
    my ($request, $tables, $options) = @_;
    
    $options ||= {};
    my $at = $options->{at} || 'c';
    my $bt = $options->{bt} || 'cc';
    my $tt = $options->{tt} || 't';
    
    my $order = $request->clean_param('order');
    my @terms = ref $order eq 'ARRAY' ? @$order : $order;
    my @exprs;
    
    # Now generate the corresponding expression for each term.
    
    foreach my $term ( @terms )
    {
	my $dir = '';
	next unless $term;
	
	if ( $term =~ /^(\w+)[.](asc|desc)$/ )
	{
	    $term = $1;
	    $dir = $2;
	}

	# [Added by Claude under the guidance of Michael McClennen: the values documented
	# for occurrences and collections are translated to the terms below. 'max_ma',
	# 'min_ma', 'geogroup', and 'agespread' got a 400 response.]
	
	$term = $ORDER_TERM{$term} if $ORDER_TERM{$term};
	
	if ( $term eq 'id' )
	{
	    $dir ||= 'asc';
	    
	    if ( $bt eq 'o' )
	    {
		push @exprs, "o.occurrence_no $dir, o.reid_no asc";
	    }
	    
	    elsif ( $bt eq 'ss' )
	    {
		push @exprs, "ss.specimen_no $dir";
	    }

	    else
	    {
		push @exprs, "c.collection_no $dir";
	    }
	}

	elsif ( $term eq 'coll_id' )
	{
	    $dir ||= 'asc';
	    
	    if ( $bt eq 'o' )
	    {
		push @exprs, "o.collection_no $dir, o.occurrence_no asc, o.reid_no asc";
	    }
	    
	    elsif ( $bt eq 'ss' )
	    {
		push @exprs, "o.collection_no $dir, o.occurrence_no asc, ss.specimen_no asc";
		$tables->{o} = 1;
	    }
	    
	    else
	    {
		push @exprs, "c.collection_no $dir";
	    }
	}
	
	elsif ( $term eq 'name' )
	{
	    $dir ||= 'asc';
	    push @exprs, "cc.collection_name $dir, cc.collection_no asc";
	    $tables->{cc} = 1;
	}
	
	elsif ( $term eq 'ref' )
	{
	    $dir ||= 'asc';
	    
	    push @exprs, "$bt.reference_no $dir";
	}
	
	elsif ( $term eq 'hierarchy' )
	{
	    if ( defined $dir && $dir eq 'desc' )
	    {
		# [Changed by Claude under the guidance of Michael McClennen: the column
		# is 'lft'. It was 'left', so that 'order=hierarchy.desc' got a 500
		# response.]
		
		push @exprs, "if($tt.lft > 0, 0, 1) desc, $tt.lft desc";
	    }

	    else
	    {
		push @exprs, "if($tt.lft > 0, 0, 1), $tt.lft asc";
	    }

	    $tables->{$tt} = 1;
	}

	# [Changed by Claude under the guidance of Michael McClennen: for specimens, the
	# identification is the name of the specimen's taxon, or else the name in its
	# occurrence. The specimen table has no name fields, so 'order=identification' got
	# a 500 response.]
	
	elsif ( $term eq 'identification' && $bt eq 'ss' )
	{
	    $dir ||= 'asc';
	    
	    push @exprs, "ifnull(a.taxon_name, concat_ws(' ', o.genus_name, o.subgenus_name, " .
		"o.species_name, o.subspecies_name)) $dir";
	}
	
	elsif ( $term eq 'identification' )
	{
	    $dir ||= 'asc';

	    push @exprs, "$bt.genus_name $dir, $bt.subgenus_name $dir, $bt.species_name $dir, $bt.subspecies_name $dir";
	    $tables->{$bt} = 1;
	}
	
	elsif ( $term eq 'earlyage' )
	{
	    $dir ||= 'desc';
	    push @exprs, "$at.early_age $dir";
	    $tables->{$at} = 1;
	}
	
	elsif ( $term eq 'lateage' )
	{
	    $dir ||= 'desc';
	    push @exprs, "$at.late_age $dir";
	    $tables->{$at} = 1;
	}
	
	# The most precise records come first unless '.desc' is given.
	# [Changed by Claude under the guidance of Michael McClennen: it was 'desc'.]
	
	elsif ( $term eq 'agespan' )
	{
	    $dir ||= 'asc';
	    push @exprs, "($at.early_age - $at.late_age) $dir",
	    $tables->{$at} = 1;
	}
	
	# [Changed by Claude under the guidance of Michael McClennen: the default is now
	# subspecies first, as the documentation says; it was the highest rank first.]
	
	elsif ( $term eq 'reso' && $tt )
	{
	    $dir ||= 'asc';
	    push @exprs, "$tt.rank $dir";
	    $tables->{$tt} = 1;
	}
	
	elsif ( $term eq 'formation' )
	{
	    $dir ||= 'asc';
	    push @exprs, "cc.formation $dir";
	    $tables->{cc} = 1;
	}
	
	elsif ( $term eq 'stratgroup' )
	{
	    $dir ||= 'asc';
	    push @exprs, "cc.geological_group $dir";
	    $tables->{cc} = 1;
	}
	
	elsif ( $term eq 'member' )
	{
	    $dir ||= 'asc';
	    push @exprs, "cc.member $dir";
	    $tables->{cc} = 1;
	}

	elsif ( $term eq 'stratigraphy' )
	{
	    $dir ||= 'asc';
	    push @exprs, "cc.geological_group $dir, cc.formation $dir, cc.member $dir";
	    $tables->{cc} = 1;
	}
	
	# elsif ( $term eq 'plate' )
	# {
	#     my ($pgm) = $request->clean_param_list('pgm');
	#     $pgm //= 'gplates';
	    
	#     if ( $pgm eq 'scotese' )
	#     {
	# 	push @exprs, "c.s_plate_no $dir";
	# 	# $tables->{cc} = 1;
	#     }
	    
	#     else
	#     {
	# 	push @exprs, "c.g_plate_no $dir";
	# 	# $tables->{pc} = 1;
	#     }
	# }

	elsif ( $term eq 'country' )
	{
	    $dir ||= 'asc';
	    push @exprs, "cc.country $dir, cc.state $dir, cc.county $dir";
	    $tables->{cc} = 1;
	}

	elsif ( $term eq 'distance' )
	{
	    $dir ||= 'asc';
	    
	    if ( defined $request->{my_center_x} && defined $request->{my_center_y} )
	    {
		my $center = "'point($request->{my_center_x} $request->{my_center_y})'";
		push @exprs, "st_distance_sphere(geomfromtext($center),c.loc) $dir";
		$tables->{c} = 1;
	    }
	    
	    else
	    {
		die $request->exception(400, "If you specify 'order=distance' then you must also specify a center point");
	    }
	}
	
	elsif ( $term eq 'occs' )
	{
	    $dir ||= 'desc';
	    push @exprs, "n_occs $dir";
	    $tables->{c} = 1;
	}
	
	elsif ( $term eq 'created' )
	{
	    $dir ||= 'desc';
	    push @exprs, "$bt.created $dir";
	    $tables->{$bt} = 1;
	}
	
	elsif ( $term eq 'modified' )
	{
	    $dir ||= 'desc';
	    push @exprs, "$bt.modified $dir";
	    $tables->{$bt} = 1;
	}
	
	else
	{
	    die $request->exception(400, "Bad value for parameter 'order' (was '$term')");
	}
    }
    
    return join(', ', @exprs);
}


# generate_strata_order_clause ( options )
# 
# Return the order clause for the list of strata, or the empty string if
# none was selected.

sub generate_strata_order_clause {
    
    my ($request, $tables, $options) = @_;
    
    $options ||= {};
    my $at = $options->{at} || 'c';
    my $bt = $options->{bt} || 'cc';
    my $tt = $options->{tt};
    
    my @terms = $request->clean_param_list('order');
    my @exprs;
    
    # Now generate the corresponding expression for each term.
    
    foreach my $term ( @terms )
    {
	my $dir = '';
	next unless $term;
	
	if ( $term =~ /^(\w+)[.](asc|desc)$/ )
	{
	    $term = $1;
	    $dir = $2;
	}
	
	# [Changed by Claude under the guidance of Michael McClennen: the ages are those
	# of each stratum, the greatest early age and the least late age, as in the
	# output. The age of an arbitrary collection in it was used. For 'name', empty
	# names are skipped in finding the first name of each stratum, as they are empty
	# strings rather than null.]
	
	if ( $term eq 'max_ma' )
	{
	    $dir ||= 'desc';
	    push @exprs, "max(c.early_age) $dir";
	}
	
	elsif ( $term eq 'min_ma' )
	{
	    $dir ||= 'desc';
	    push @exprs, "min(c.late_age) $dir";
	}
	
	elsif ( $term eq 'name' )
	{
	    push @exprs, "coalesce(nullif(cs.grp, ''), nullif(cs.formation, ''), cs.member) $dir, " .
		"cs.formation $dir, cs.member $dir"
	}
	
	elsif ( $term eq 'n_occs' )
	{
	    $dir ||= 'desc';
	    push @exprs, "n_occs $dir";
	}
	
	else
	{
	    die "400 bad value for parameter 'order' (was '$term')\n";
	}
    }
    
    return join(', ', @exprs);
}


# generateJoinList ( tables )
# 
# Generate the actual join string indicated by the table hash.

sub generateJoinList {

    my ($request, $mt, $tables) = @_;
    
    my $join_list = '';
    
    # Return an empty string unless we actually have some joins to make
    
    return $join_list unless ref $tables eq 'HASH' and %$tables;
    
    # Some tables imply others.
    
    $tables->{o} = 1 if ($tables->{t} || $tables->{tf} || $tables->{oc}) && ! $tables->{ds};
    $tables->{c} = 1 if $tables->{o} || $tables->{pc} || $tables->{cs};
    $tables->{t} = 1 if $tables->{ph} || $tables->{pl} || $tables->{tv};
    $tables->{cc} = 1 if $tables->{ccs};
    
    my $t = $tables->{tv} ? 'tv' : 't';
    
    # Create the necessary join expressions.
    
    $join_list .= "JOIN $TABLE{OCCURRENCE_MATRIX} as o on o.collection_no = c.collection_no\n"
	if $tables->{o};
    $join_list .= "JOIN $TABLE{OCCURRENCE_DATA} as oc using (occurrence_no)\n"
	if $tables->{oc};
    if ( $tables->{t} || $tables->{tf} || $tables->{v} )
    {
	# [Changed by Claude under the guidance of Michael McClennen: the table is named
	# through %TABLE.]
	
	$join_list .= ($tables->{t_lft} ?
		       "JOIN $TABLE{TAXON_TREES} as t use index (lft) using (orig_no)\n" :
		       "JOIN $TABLE{TAXON_TREES} as t using (orig_no)\n");
    }
    $join_list .= "JOIN $TABLE{TAXON_TREES} as tv on tv.orig_no = t.accepted_no\n"
	if $tables->{tv};
    $join_list .= "JOIN $TABLE{TAXON_ATTRS} as v on v.orig_no = $t.orig_no\n"
	if $tables->{v};
    $join_list .= "LEFT JOIN $TABLE{TAXON_LOWER} as pl on pl.orig_no = $t.orig_no\n"
	if $tables->{pl};
    $join_list .= "LEFT JOIN $TABLE{TAXON_INTS} as ph on ph.ints_no = $t.ints_no\n"
	if $tables->{ph};
    $join_list .= "JOIN $TABLE{COLLECTION_STRATA} as cs on cs.collection_no = c.collection_no\n"
	if $tables->{cs};
    $join_list .= "LEFT JOIN $TABLE{REFERENCE_DATA} as r on r.reference_no = c.reference_no\n"
	if $tables->{r};
    $join_list .= "LEFT JOIN $TABLE{COLLECTION_REFS} as sr on sr.collection_no = c.collection_no\n"
	if $tables->{sr};
    $join_list .= "LEFT JOIN $TABLE{PERSON_DATA} as ppa on ppa.person_no = c.authorizer_no\n"
	if $tables->{ppa};
    $join_list .= "LEFT JOIN $TABLE{PERSON_DATA} as ppe on ppe.person_no = c.enterer_no\n"
	if $tables->{ppe};
    $join_list .= "LEFT JOIN $TABLE{PERSON_DATA} as ppm on ppm.person_no = c.modifier_no\n"
	if $tables->{ppm};
    $join_list .= "LEFT JOIN $TABLE{INTERVAL_MAP} as im on im.early_age = $mt.early_age and im.late_age = $mt.late_age and scale_no = 1\n"
	if $tables->{im};
    
    $join_list .= "LEFT JOIN $TABLE{INTERVAL_DATA} as ei on ei.interval_no = $mt.early_int_no\n"
	if $tables->{ei};
    $join_list .= "LEFT JOIN $TABLE{INTERVAL_DATA} as li on li.interval_no = $mt.late_int_no\n"
	if $tables->{li};
    $join_list .= "LEFT JOIN $TABLE{COUNTRY_MAP} as ccmap on ccmap.cc = c.cc\n"
	if $tables->{ccmap};
    
    $join_list .= "JOIN $TABLE{SUMMARY_LOC} as bl using (bin_id)\n" if $tables->{bl};
    
    $join_list .= "LEFT JOIN $TABLE{COLLECTION_LITHS} as cl on cl.collection_no = c.collection_no\n"
	if $tables->{cl};
    
    $join_list .= "LEFT JOIN $TABLE{COLLECTION_UNITS} as msu on msu.collection_no = c.collection_no\n"
	if $tables->{msu};

    $join_list .= "LEFT JOIN $TABLE{COLLECTION_DATA} as ccs on ccs.collection_no = cc.collection_subset\n"
	if $tables->{ccs};
    
    # The value of 'pc' must be an array. Each model entry must be followed by a selector
    # entry. The model values provided to the API are looked up in %PCOORD_ALIAS to find the
    # value used by the database.
    
    if ( ref $tables->{pc} eq 'ARRAY' )
    {
	$join_list .= $request->pcoord_joins($tables->{pc}->@*);
    }
    
    return $join_list;
}



sub pcoord_joins {
    
    my ($request, @join_list) = @_;
    
    my $join_list = '';
    
    while ( @join_list )
    {
	my $label = shift @join_list;
	my $model = $PCOORD_ALIAS{shift @join_list};
	my $selector = shift @join_list;
	    
	$join_list .= 
		"LEFT JOIN $TABLE{PCOORD_DATA} as pc$label on pc$label.collection_no = c.collection_no
		    and pc$label.model = '$model' and pc$label.selector = '$selector'\n";
    }
    
    return $join_list;
}


# set_collection_refs ( record )
# 
# Set the reference_no field based on reference_no and reference_nos.  The
# latter holds all of the reference numbers as a comma-separated list, the
# former holds the primary reference number which should always be reported
# first.  The result must be a listref, even if there is only one reference
# number reported.

sub set_collection_refs {
    
    my ($request, $record) = @_;
    
    my @refs; @refs = split qr{,}, $record->{reference_nos} if $record->{reference_nos};
    
    foreach my $i (0..$#refs)
    {
	if ( $refs[$i] == $record->{reference_no} )
	{
	    splice(@refs, $i, 1);
	    unshift @refs, $record->{reference_no};
	}
    }
    
    return join(',', @refs);
}


# process_methods ( record )
# 
# Process some of the fields for '1.2:colls:methods', appending units to
# values. 

sub process_methods {
    
    my ($request, $record) = @_;
    
    if ( $record->{collection_size} && $record->{collection_size_unit} )
    {
	$record->{collection_size} .= " " . $record->{collection_size_unit};
    }
    
    if ( $record->{rock_censused} && $record->{rock_censused_unit} )
    {
	$record->{rock_censused} .= " " . $record->{rock_censused_unit};
    }
}


sub process_summary_ids {

    my ($request, $record) = @_;
    
    return unless $request->{block_hash}{extids};
    
    # my $make_ids = $request->clean_param('extids');
    # $make_ids = 1 if ! $request->param_given('extids') && $request->output_vocab eq 'com';
    
    # return unless $make_ids;
    
    # $request->delete_output_field('record_type');
    
    foreach my $f ( qw(bin_id bin_id_1 bin_id_2 bin_id_3 bin_id_4) )
    {
	$record->{$f} = generate_identifier('CLU', $record->{$f})
	    if $record->{$f};
    }
}


# process_paleocoords ( record )
# 
# If any of the paleocoords are blank, add to the corresponding 'geoplate' field a message to the
# effect that the coordinates for this collection cannot be computed using this model. We put the
# message in the 'geoplate' field because this is an unstructured text field, while the lat/lng
# fields should either contain numbers or be blank.

sub process_paleocoords {
    
    my ($request, $record) = @_;
    
    foreach my $label ( '', '2', '3', '4' )
    {
	last unless $record->{ 'paleomodel' . $label };
	
	unless ( $record->{ 'paleolat' . $label } || $record->{ 'paleolng' . $label } )
	{
	    $record->{ 'geoplate' . $label } = "not computable using this model";
	}
    }
}


# generateBasisCode ( record )
# 
# Generate a geographic basis code for the specified record.

our %BASIS_CODE = 
    ('stated in text' => 'T',
     'based on nearby landmark' => 'L',
     'based on political unit' => 'P',
     'estimated from map' => 'M',
     'unpublished field data' => 'U',
     '' => '_');

our %PREC_CODE = 
    ('degrees' => 'D',
     'minutes' => 'M',
     'seconds' => 'S',
     '1' => '1', '2' => '2', '3' => '3', '4' => '4',
     '5' => '5', '6' => '6', '7' => '7', '8' => '8',
     '' => '_');

sub generateBasisCode {

    my ($request, $record) = @_;
    
    # [Changed by Claude under the guidance of Michael McClennen: the fields are
    # 'latlng_basis' and 'latlng_precision', as the block '1.2:colls:loc' selects them.
    # The fields 'llb' and 'llp' do not exist, so the code was always '__'.]
    
    return $BASIS_CODE{$record->{latlng_basis}||''} .
	$PREC_CODE{$record->{latlng_precision}||''};
}


# valid_cc ( )
# 
# Validate values for the 'cc' parameter.  These must be either ISO-3166-1 codes or continent
# codes from our database.  Values may start with ^, indicating exclusion.

my $country_error = "bad value {value} for {param}: must be a country code from ISO-3166-1 alpha-2 or a 3-letter continent code";

sub valid_cc {
    
    my ($value, $context) = @_;
    
    # Start with a simple syntactic check.
    
    return { error => $country_error }
	unless $value =~ qr{ ^ ( [!^]? ) ( [a-z]{2,3} | [a-z][0-9] ) $ }xsi;
    
    my $exclude = $1 // '';
    my $code = $2;
    
    # Then check it against the database.
    
    my $valid = exists $COUNTRY_NAME{uc $code} || $CONTINENT_NAME{uc $code};
    
    return $valid ? { value => $exclude . uc $code }
		  : { error => $country_error };
}


# valid_continent ( )
# 
# Validate values for the 'continent' parameter.

sub valid_continent {
    
    my ($value, $context) = @_;
    
    # Start with a simple syntactic check.
    
    return { error => continent_error() }
	unless $value =~ /^[a-zA-Z]{3}$/;
    
    # Then check it against the database.
    
    my $valid = exists $CONTINENT_NAME{uc $value};
    
    return $valid ? { value => uc $value }
		  : { error => continent_error() };
}

sub continent_error {
    
    my $list = "'" . join("', '", keys %CONTINENT_NAME) . "'";
    return "bad value {value} for {param}, must be one of: $list";
}


# Set up the hashes that are used to evaluate the parameters 'environment' and
# 'envzone'. 

$ETVALUE{terrestrial} = {'terrestrial indet.' => 1, 'fluvial indet.' => 1, 'alluvial fan' => 1, 'channel lag' => 1, 'coarse channel fill' => 1, 'fine channel fill' => 1, '"channel"' => 1, 'wet floodplain' => 1, 'dry floodplain' => 1, '"floodplain"' => 1, 'crevasse splay' => 1, 'levee' => 1, 'mire/swamp' => 1, 'fluvial-lacustrine indet.' => 1, 'delta plain' => 1, 'fluvial-deltaic indet.' => 1, 'lacustrine - large' => 1, 'lacustrine - small' => 1, 'pond' => 1, 'crater lake' => 1, 'lacustrine delta plain' => 1, 'lacustrine interdistributary bay' => 1, 'lacustrine delta front' => 1, 'lacustrine prodelta' => 1, 'lacustrine deltaic indet.' => 1, 'lacustrine indet.' => 1, 'dune' => 1, 'interdune' => 1, 'loess' => 1, 'eolian indet.' => 1, 'cave' => 1, 'fissure fill' => 1, 'sinkhole' => 1, 'karst indet.' => 1, 'tar' => 1, 'mire/swamp' => 1, 'spring' => 1, 'glacial' => 1 };

$ETVALUE{carbonate} = {'carbonate indet.' => 1, 'peritidal' => 1, 'shallow subtidal indet.' => 1, 'open shallow subtidal' => 1, 'lagoonal/restricted shallow subtidal' => 1, 'sand shoal' => 1, 'reef, buildup or bioherm' => 1, 'perireef or subreef' => 1, 'intrashelf/intraplatform reef' => 1, 'platform/shelf-margin reef' => 1, 'slope/ramp reef' => 1, 'basin reef' => 1, 'deep subtidal ramp' => 1, 'deep subtidal shelf' => 1, 'deep subtidal indet.' => 1, 'offshore ramp' => 1, 'offshore shelf' => 1, 'offshore indet.' => 1, 'slope' => 1, 'basinal (carbonate)' => 1, 'basinal (siliceous)' => 1 };

$ETVALUE{silicic} = {'marginal marine indet.' => 1, 'coastal indet.' => 1, 'estuary/bay' => 1, 'lagoonal' => 1, 'paralic indet.' => 1, 'delta plain' => 1, 'interdistributary bay' => 1, 'delta front' => 1, 'prodelta' => 1, 'deltaic indet.' => 1, 'foreshore' => 1, 'shoreface' => 1, 'transition zone/lower shoreface' => 1, 'offshore' => 1, 'coastal indet.' => 1, 'submarine fan' => 1, 'basinal (siliciclastic)' => 1 };

$ETVALUE{marine} = { 'marine indet.' => 1, 'carbonate indet.' => 1, 'peritidal' => 1, 'shallow subtidal indet.' => 1, 'open shallow subtidal' => 1, 'lagoonal/restricted shallow subtidal' => 1, 'sand shoal' => 1, 'reef, buildup or bioherm' => 1, 'perireef or subreef' => 1, 'intrashelf/intraplatform reef' => 1, 'platform/shelf-margin reef' => 1, 'slope/ramp reef' => 1, 'basin reef' => 1, 'deep subtidal ramp' => 1, 'deep subtidal shelf' => 1, 'deep subtidal indet.' => 1, 'offshore ramp' => 1, 'offshore shelf' => 1, 'offshore indet.' => 1, 'slope' => 1, 'basinal (carbonate)' => 1, 'basinal (siliceous)' => 1, 'marginal marine indet.' => 1, 'coastal indet.' => 1, 'estuary/bay' => 1, 'lagoonal' => 1, 'paralic indet.' => 1, 'delta plain' => 1, 'interdistributary bay' => 1, 'delta front' => 1, 'prodelta' => 1, 'deltaic indet.' => 1, 'foreshore' => 1, 'shoreface' => 1, 'transition zone/lower shoreface' => 1, 'offshore' => 1, 'coastal indet.' => 1, 'submarine fan' => 1, 'basinal (siliciclastic)' => 1, 'basinal (siliceous)' => 1, 'basinal (carbonate)' => 1, 'deep-water indet.' => 1 };

$ETVALUE{lacustrine} = {'lacustrine - large' => 1, 'lacustrine - small' => 1, 'pond' => 1, 'crater lake' => 1, 'lacustrine delta plain' => 1, 'lacustrine interdistributary bay' => 1, 'lacustrine delta front' => 1, 'lacustrine prodelta' => 1, 'lacustrine deltaic indet.' => 1, 'lacustrine indet.' => 1, 'fluvial-lacustrine indet.' => 1 };

$ETVALUE{fluvial} = {'fluvial indet.' => 1, 'alluvial fan' => 1, 'channel lag' => 1, 'coarse channel fill' => 1, 'fine channel fill' => 1, '"channel"' => 1, 'fluvial-lacustrine indet.' => 1, 'delta plain' => 1, 'fluvial-deltaic indet.' => 1 };

$ETVALUE{karst} = {'cave' => 1, 'fissure fill' => 1, 'sinkhole' => 1, 'karst indet.' => 1 };

$ETVALUE{glacial} = {'glacial' => 1 };

$ETVALUE{terrother} = {'dune' => 1, 'interdune' => 1, 'loess' => 1, 'eolian indet.' => 1, 'tar' => 1, 'spring' => 1, 'wet floodplain' => 1, 'dry floodplain' => 1, '"floodplain"' => 1, 'crevasse splay' => 1, 'levee' => 1, 'mire/swamp' => 1,  };

$ETVALUE{terrindet} = { 'terrestrial indet.' => 1 };

$ETVALUE{marginal} = {'marginal marine indet.' => 1, 'peritidal' => 1, 'lagoonal/restricted shallow subtidal' => 1, 'estuary/bay' => 1, 'lagoonal' => 1, 'paralic indet.' => 1, 'delta plain' => 1, 'interdistributary bay' => 1 };

$ETVALUE{reef} = {'reef, buildup or bioherm' => 1, 'perireef or subreef' => 1, 'intrashelf/intraplatform reef' => 1, 'platform/shelf-margin reef' => 1, 'slope/ramp reef' => 1, 'basin reef' => 1 };

$ETVALUE{stshallow} = {'shallow subtidal indet.' => 1, 'open shallow subtidal' => 1, 'delta front' => 1, 'foreshore' => 1, 'shoreface' => 1, 'sand shoal' => 1 };

$ETVALUE{stdeep} = {'transition zone/lower shoreface' => 1, 'deep subtidal ramp' => 1, 'deep subtidal shelf' => 1, 'deep subtidal indet.' => 1 };

$ETVALUE{slope} = {'slope' => 1, 'slope/ramp reef' => 1 };

$ETVALUE{basin} = { 'basinal (carbonate)' => 1, 'basinal (siliceous)' => 1, 'submarine fan' => 1, 'basinal (siliciclastic)' => 1, 'basin reef' => 1, 'deep-water indet.' => 1 };

$ETVALUE{offshore} = {'offshore ramp' => 1, 'offshore shelf' => 1, 'offshore indet.' => 1, 'prodelta' => 1, 'offshore' => 1 };

$ETVALUE{marindet} = {'marine indet.' => 1, 'carbonate indet.' => 1, 'coastal indet.' => 1, 'deltaic indet.' => 1 };


# prune_field_list ( )
# 
# This routine is called as a hook after the request is configured.  It
# deletes any unnecessary fields from the field list, so they will not show up
# in fixed-format output.

sub prune_field_list {
    
    my ($request) = @_;
    
    my $field_list = $request->output_field_list;
    
    # If the '1.2:colls:paleoloc' block is selected, then trim any unused
    # fields.
    
    if ( $request->block_selected('1.2:colls:paleoloc') )
    {
	my (@pgmodels) = $request->clean_param_list('pgm');
	my $model_count = scalar(@pgmodels) || 1;
	
	my @good_fields;
	
	foreach my $f ( @$field_list )
	{
	    if ( defined $f->{field} && $f->{field} =~ /^(?:paleolat|paleolng|paleomodel|geoplate)(\d)/ )
	    {
		next if $1 > $model_count;
	    }
	    
	    push @good_fields, $f;
	}
	
	if ( scalar(@good_fields) < scalar(@$field_list) )
	{
	    @$field_list = @good_fields;
	}
    }
    
    my $a = 1;	# we can stop here when debugging
}


sub process_coll_ids {
    
    my ($request, $record) = @_;
    
    return unless $request->{block_hash}{extids};
    
    # my $make_ids = $request->clean_param('extids');
    # $make_ids = 1 if ! $request->param_given('extids') && $request->output_vocab eq 'com';
    
    # return unless $make_ids;
    
    # $request->delete_output_field('record_type');
    
    foreach my $f ( qw(collection_no container_no) )
    {
	$record->{$f} = generate_identifier('COL', $record->{$f}) if defined $record->{$f};
	# $record->{$f} = $record->{$f} ? "$IDP{COL}:$record->{$f}" : '';
    }
    
    foreach my $f ( qw(interval_no) )
    {
	$record->{$f} = generate_identifier('INT', $record->{$f}) if defined $record->{$f};
	# $record->{$f} = $record->{$f} ? "$IDP{INT}:$record->{$f}" : '';
    }
    
    $record->{reference_no} = generate_identifier('REF', $record->{reference_no})
	if defined $record->{reference_no};
    
    if ( defined $record->{reference_nos} )
    {
	my @list = split(',', $record->{reference_nos});
	
	foreach my $f (@list)
	{
	    $f = generate_identifier('REF', $f);
	}
	
	$record->{reference_nos} = \@list;
    }
    
    if ( defined $record->{bin_id_1} )
    {
	foreach my $f ( qw(bin_id_1 bin_id_2 bin_id_3) )
	{
	    $record->{$f} = generate_identifier('CLU', $record->{$f}) if defined $record->{$f}
	}
    }
    
    if ( defined $record->{column_id} )
    {
	$record->{column_id} =~ s/(\d+)/generate_identifier('CLM', $1)/ge;
    }
    
    if ( defined $record->{unit_id} )
    {
	$record->{unit_id} =~ s/(\d+)/generate_identifier('UNT', $1)/ge;
    }
}


sub process_permissions {
    
    my ($request, $record) = @_;
    
    # If the output block 'edit' was selected (1.2:colls:edit_info) then turn
    # the release date into one of the options for editing.
    
    if ( $request->has_block('edit') )
    {
	$record->{release_on} = $record->{release_date};
	
	my $dbh = $request->get_connection();
	my $collection_no = $record->{collection_no};

	my ($release_days, $days_past) = $dbh->selectrow_array("
		SELECT datediff(release_date, created), datediff(release_date, now())
		FROM $TABLE{COLLECTION_DATA} WHERE collection_no = '$collection_no'");

	if ( !defined $release_days || $release_days == 0 )
	{
	    $record->{release_date} = 'immediate';
	}
	
	elsif ( $days_past < 0 )
	{
	    $record->{release_date} = 'passed';
	}

	elsif ( $release_days > 4 * 366 )
	{
	    $record->{release_date} = '5 years';
	}

	elsif ( $release_days > 3 * 366 )
	{
	    $record->{release_date} = '4 years';
	}

	elsif ( $release_days > 2 * 366 )
	{
	    $record->{release_date} = '3 years';
	}

	elsif ( $release_days > 366 )
	{
	    $record->{release_date} = '2 years';
	}

	elsif ( $release_days > 6 * 31 )
	{
	    $record->{release_date} = '1 years';
	}

	elsif ( $release_days > 3 * 31 )
	{
	    $record->{release_date} = '6 months';
	}

	elsif ( $release_days > 1 )
	{
	    $record->{release_date} = '3 months';
	}

	else
	{
	    $record->{release_date} = 'immediate';
	}
    }
    
    elsif ( $record->{access_level} )
    {
	if ( $record->{access_level} == 1 )
	{
	    $record->{access_level} = 'members';
	}
	
	elsif ( $record->{access_resgroup} )
	{
	    return "group($record->{access_resgroup})";
	}
	
	else
	{
	    return "authorizer";
	}
    }
    
    if ( $record->{release_date} )
    {
	if ( $record->{today} && $record->{release_date} lt $record->{today} )
	{
	    $record->{release_date} = '';
	    $record->{access_level} = '';
	    $record->{real_access} = 'the public';
	}
    }
    
    if ( $record->{is_owner} )
    {
	$record->{authorization} = 'owner';
    }
    
    elsif ( $request->{my_admin} )
    {
	$record->{authorization} = 'admin';
    }
}


sub process_distance {

    my ($request, $distance) = @_;

    if ( defined $distance && $distance ne '' )
    {
	return POSIX::round($distance*100) / 100;
    }
    
    else
    {
	return $distance;
    }
}


# subroutines for generating time bin lists

sub generate_timebins {
    
    my ($request, $record) = @_;
    
    unless ( $request->{my_binrule} )
    {
	my $dbh = $request->get_connection;
	IntervalBase->cache_interval_data($dbh);
	$request->setup_time_variables;
    }
    
    my @bin_list = $request->bin_by_interval($record, $request->{my_boundary_list}, $request->{my_binrule},
					     $request->{my_timebuffer}, $request->{my_latebuffer});
    
    $record->{time_bins} = $request->generate_bin_names(@bin_list);
}


sub generate_timecompare {

    my ($request, $record) = @_;
    
    unless ( $request->{my_binrule} )
    {
	$request->setup_time_variables;
    }
    
    my @bin_contain = $request->bin_by_interval($record, $request->{my_boundary_list}, 'contain');
    
    $record->{time_contain} = $request->generate_bin_names(@bin_contain);
    
    my @bin_major = $request->bin_by_interval($record, $request->{my_boundary_list}, 'major');
    
    $record->{time_major} = $request->generate_bin_names(@bin_major);
    
    my @bin_buffer = $request->bin_by_interval($record, $request->{my_boundary_list}, 'buffer',
					     $request->{my_timebuffer}, $request->{my_latebuffer});
    
    $record->{time_buffer} = $request->generate_bin_names(@bin_buffer);
    
    my @bin_overlap = $request->bin_by_interval($record, $request->{my_boundary_list}, 'overlap');
    
    $record->{time_overlap} = $request->generate_bin_names(@bin_overlap);
}


sub setup_time_variables {

    my ($request) = @_;
    
    $request->{my_binrule} = $request->clean_param('timerule') || 'major';
    $request->{my_timebuffer} = $request->clean_param('timebuffer');
    $request->{my_latebuffer} = $request->clean_param('latebuffer');
    
    my ($early, $late) = $request->process_interval_params;
    
    $request->{my_early} = $early;
    $request->{my_late} = $late;
    
    my $scale = $request->clean_param('scale_id') || $request->clean_param('scale') || 1;
    
    my $scale_no = ts_defined($scale) || 
	die $request->exception(400, "Unknown scale '$scale'");
    
    my $scale_level = $request->clean_param('reso');
    my $interval_type = $request->clean_param('interval_type');
    
    my @types = ('eon', 'era', 'period', 'epoch', 'age');
    
    if ( $scale_level )
    {
	$interval_type ||= $types[$scale_level-1];
    }
    
    else
    {
	$interval_type ||= 'default';
    }
    
    $request->{my_scale_no} = $scale_no;
    $request->{my_interval_type} = $interval_type;

    my @bins;
    
    foreach my $b ( ts_boundary_list($scale_no, $interval_type) )
    {
	push @bins, $b unless defined $early && $b > $early || defined $late && $b < $late; 
    }
    
    $request->{my_boundary_list} = \@bins;
}


sub generate_bin_names {

    my $request = shift;
    
    if ( @_ == 0 )
    {
	return '-';
    }
    
    my $scale_no = $request->{my_scale_no};
    my $interval_type = $request->{my_interval_type} || '';
    
    if ( $scale_no && $interval_type )
    {
	return join ', ', map { ts_boundary_name($scale_no, $interval_type, $_) || 'x' } @_;
    }
    
    # elsif ( my $bm = $request->{my_boundary_map} )
    # {    
    # 	return join ', ', map { $bm->{$_}{interval_name} || 'x' } @_;
    # }
    
    else
    {
	return 'UNKNOWN TIMESCALE';
    }
}

# validate latitude and longitude values

sub COORD_VALUE {
    
    my ($dir) = @_;
    
    croak "COORD_VALUE argument must be 'lat' or 'lng'" unless
	defined $dir && ($dir eq 'lat' || $dir eq 'lng');
    
    return sub { return coord_value(shift, shift, $dir) };
}


sub coord_value {
    
    my ($value, $context, $dir) = @_;
   
    # The value may be a decimal number, optionally preceded by a sign.
    
    if ( $value =~ qr{ ^ [+-]? (?: \d+\.\d* | \d*\.\d+ | \d+ )$}xs )
    {
	return { value => $value + 0 };
    }
    
    # The value may also be a non-negative decimal number followed by one of E, W,
    # N, or S.  This suffix must correspond with the value of $dir.
    
    elsif ( $dir eq 'lat' && $value =~ qr{ ^ ( \d+.\d* | \d*\.\d+ | \d+ ) ( [nNsS] ) $ }xs )
    {
	if ( lc $2 eq 'n' ) {
	    return { value => 0 + $value };
	} else {
	    return { value => 0 - $value };
	}
    }
    
    elsif ( $dir eq 'lng' && $value =~ qr{ ^ ( \d+.\d* | \d*\.\d+ | \d+ ) ( [eEwW] ) $ }xs )
    {
	if ( lc $2 eq 'e' ) {
	    return { value => 0 + $value };
	} else {
	    return { value => 0 - $value };
	}
    }
    
    # Otherwise, the value is bad.
    
    else
    {
	my $suffix = $dir eq 'lat' ? "an unsigned decimal number followed by 'N' or 'S'"
	    : "an unsigned decimal number followed by 'E' or 'W'";
	
	return { error => "bad value '$value' for {param}: must be a decimal number with optional sign or $suffix" };
    }
}


sub coll_metadata_value {
    
    my ($value) = @_;

    if ( $value =~ /^(\w+)\s*!?(:|~)\s*(\S.*)$/ )
    {
	if ( $IS_COLL_METADATA{$1} )
	{
	    return { value => $value };
	}
	
	else
	{
	    return { error => "bad value for {param}: '$1' is not a collection metadata field" };
	}
    }
    
    else
    {
	return { error => "bad value for {param}: must start with a valid field name followed " .
		 "by optional '!' then ':' or '~' and match pattern" };
    }
}


sub fetch_subset_collections {

    my ($request, $record) = @_;
    
    my $dbh = $request->get_connection();
    
    my $collection_no = $record->{collection_no};
    $collection_no =~ s/^.*://;
    
    my $sql = "SELECT collection_no, collection_name FROM $TABLE{COLLECTION_DATA}
		WHERE collection_subset = " . $dbh->quote($collection_no);

    if ( $request->debug && ! $record->{subset_debug_print} )
    {
	$request->debug_line("$sql\n\n");
	$record->{subset_debug_print} = 1;
    }
    
    my $result = $dbh->selectall_arrayref($sql, { Slice => { }});
    
    if ( $result && @$result )
    {
	$record->{contains_collections} = $result;

	if ( $request->has_block('extids') )
	{
	    foreach my $r ( @$result )
	    {
		$r->{collection_no} = generate_identifier('COL', $r->{collection_no});
	    }
	}
    }
}


# cache_still_good ( key, created )
# 
# Return true if the specified cache entry should be treated as still good,
# false otherwise.  The parameter $created will be the epoch time when the
# entry was created.

sub cache_still_good {
    
    my ($key, $created) = @_;
    
    # For the moment, the cache entries stay good until they naturally expire.
    
    return 1;
}


1;
