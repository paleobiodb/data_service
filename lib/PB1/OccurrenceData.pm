# 
# OccurrenceData
# 
# A class that returns information from the PaleoDB database about a single
# occurence or a category of occurrences.  It is a subclass of 'CollectionData'.
# 
# [Changed by Claude under the guidance of Michael McClennen: data1.1 rework. The
# operations run the data1.2 code, so the old query code was removed.]
# 
# Author: Michael McClennen

use strict;

package PB1::OccurrenceData;

use HTTP::Validate qw(:validators);

use TaxonDefs qw(%RANK_STRING);

use Moo::Role;


our (@REQUIRES_ROLE) = qw(PB1::CommonData PB1::ReferenceData PB1::TaxonData PB1::CollectionData);


# initialize ( )
# 
# This routine is called by the DataService module, and allows us to define
# the elements necessary to handle the operations implemented by this class.

sub initialize {
    
    my ($self, $ds) = @_;
    
    # We start by defining an output map for this class.
    
    $ds->define_output_map('1.1:occs:basic_map' =>
	{ value => 'coords', maps_to => '1.1:occs:geo' },
	     "The latitude and longitude of this occurrence",
        { value => 'attr', maps_to => '1.1:colls:attr' },
	    "The attribution of the occurrence: the author name(s) from",
	    "the primary reference, and the year of publication.  If no reference",
	    "is recorded for this occurrence, the reference for its collection is used.",
	{ value => 'ident', maps_to => '1.1:occs:ident' },
	    "The actual taxonomic name by which this occurrence was identified",
	{ value => 'phylo', maps_to => '1.1:occs:phylo' },
	    "Additional information about the taxonomic classification of the occurence",
	{ value => 'genus', maps_to => '1.1:occs:genus' },
	    "The genus (if known) and subgenus (if any) corresponding to each occurrence.",
	    "This is a subset of the information provided by C<phylo>.",
        { value => 'loc', maps_to => '1.1:colls:loc' },
	    "Additional information about the geographic locality of the occurrence",
	{ value => 'paleoloc', maps_to => '1.1:colls:paleoloc' },
	    "Information about the paleogeographic locality of the occurrence,",
	    "evaluated according to the model specified by the parameter C<pgm>.",
	{ value => 'prot', maps_to => '1.1:colls:prot' },
	    "Indicate whether the containing collection is on protected land",
        { value => 'time', maps_to => '1.1:colls:time' },
	    "Additional information about the temporal locality of the occurrence",
	{ value => 'strat', maps_to => '1.1:colls:strat' },
	    "Basic information about the stratigraphic context of the occurrence.",
	{ value => 'stratext', maps_to => '1.1:colls:stratext' },
	    "Detailed information about the stratigraphic context of the occurrence.",
	    "This includes all of the information from C<strat> plus extra fields.",
	{ value => 'lith', maps_to => '1.1:colls:lith' },
	    "Basic information about the lithological context of the occurrence.",
	{ value => 'lithext', maps_to => '1.1:colls:lithext' },
	    "Detailed information about the lithological context of the occurrence.",
	    "This includes all of the information from C<lith> plus extra fields.",
	{ value => 'abund', maps_to => '1.1:occs:abund' },
	    "Information about the abundance of this occurrence in the collection",
	{ value => 'geo', maps_to => '1.1:colls:geo' },
	    "Information about the geological context of the occurrence",
        { value => 'rem', maps_to => '1.1:colls:rem' },
	    "Any additional remarks that were entered about the containing collection.",
        { value => 'ref', maps_to => '1.1:refs:primary' },
	    "The primary reference for the occurrence, as formatted text.",
	    "If no reference is recorded for this occurrence, the primary reference for its",
	    "collection is returned.",
	{ value => 'ent', maps_to => '1.1:common:ent' },
	    "The identifiers of the people who authorized, entered and modified this record",
	{ value => 'entname', maps_to => '1.1:common:entname' },
	    "The names of the people who authorized, entered and modified this record",
        { value => 'crmod', maps_to => '1.1:common:crmod' },
	    "The C<created> and C<modified> timestamps for the occurrence record");
    
    # Then define those blocks which are not already defined in
    # CollectionData.pm 
    
    $ds->define_block('1.1:occs:basic' =>
	{ select => ['o.occurrence_no', 'o.reid_no', 'o.latest_ident', 'o.collection_no', 'o.taxon_no',
             'ts.spelling_no as matched_no', 'ts.name as matched_name', 'ts.rank as matched_rank', 'ts.lft as tree_seq',
             'ei.interval_name as early_interval', 'li.interval_name as late_interval',
             'o.genus_name', 'o.genus_reso', 'o.subgenus_name', 'o.subgenus_reso', 'o.species_name', 'o.species_reso',
             'o.early_age', 'o.late_age', 'o.reference_no'],
	  tables => ['o', 't', 'ts', 'ei', 'li'] },
	{ set => '*', from => '*', code => \&process_basic_record },
	{ output => 'occurrence_no', dwc_name => 'occurrenceID', com_name => 'oid' },
	    "A positive integer that uniquely identifies the occurrence",
	{ output => 'record_type', value => 'occurrence', com_name => 'typ', com_value => 'occ',
	  dwc_value => 'Occurrence',  },
	    "The type of this object: 'occ' for an occurrence",
	{ output => 'reid_no', com_name => 'eid', if_field => 'reid_no' },
	    "If this occurrence was reidentified, a positive integer that uniquely identifies the reidentification",
	{ output => 'superceded', com_name => 'sps', value => 1, not_field => 'latest_ident' },
	    "The value of this field will be true if this occurrence was later identified under a different taxon",
	{ output => 'collection_no', com_name => 'cid', dwc_name => 'CollectionId' },
	    "The identifier of the collection with which this occurrence is associated.",
	{ output => 'taxon_name', com_name => 'tna', dwc_name => 'associatedTaxa' },
	    "The taxonomic name by which this occurrence is identified",
	{ set => 'taxon_rank', lookup => \%RANK_STRING, if_vocab => 'pbdb' },
	{ output => 'taxon_rank', dwc_name => 'taxonRank', com_name => 'rnk' },
	    "The taxonomic rank of the name, if this can be determined",
	{ output => 'taxon_no', com_name => 'tid' },
	    "The unique identifier of the identified taxonomic name.  If this is empty, then",
	    "the name was never entered into the taxonomic hierarchy stored in this database and",
	    "we have no further information about the classification of this occurrence.",
	{ output => 'matched_name', com_name => 'mna' },
	    "The senior synonym and/or currently accepted spelling of the closest matching name in",
	    "the database to the identified taxonomic name, if any is known, and if this name",
	    "is different from the value of C<taxon_name>.",
	{ set => 'matched_rank', lookup => \%RANK_STRING, if_vocab => 'pbdb' },
	{ output => 'matched_rank', com_name => 'mra' },
	    "The taxonomic rank of the matched name, if different from the value of C<taxon_rank>",
	{ output => 'matched_no', com_name => 'mid' },
	    "The unique identifier of the closest matching name in the database to the identified",
	    "taxonomic name, if any is known.",
	{ set => '*', code => \&PB1::CollectionData::fixTimeOutput },
	{ output => 'early_interval', com_name => 'oei', pbdb_name => 'early_interval' },
	    "The specific geologic time range associated with this collection (not necessarily a",
	    "standard interval), or the interval that begins the range if C<late_interval> is also given",
	{ output => 'late_interval', com_name => 'oli', pbdb_name => 'late_interval', dedup => 'early_interval' },
	    "The interval that ends the specific geologic time range associated with this collection,",
	    "if different from the value of C<early_interval>",
	{ output => 'early_age', com_name => 'eag' },
	    "The early bound of the geologic time range associated with this occurrence (in Ma)",
	{ output => 'late_age', com_name => 'lag' },
	    "The late bound of the geologic time range associated with this occurrence (in Ma)",
	{ set => 'reference_no', append => 1 },
	{ output => 'reference_no', com_name => 'rid' },
	    "The identifier(s) of the references from which this data was entered");
    
    $ds->define_block('1.1:occs:ident' =>
	{ select => ['o.genus_name', 'o.genus_reso', 'o.subgenus_name',
		     'o.subgenus_reso', 'o.species_name', 'o.species_reso'],
	  tables => 'o' },
	{ output => 'genus_name', com_name => 'idt' },
	    "The taxonomic name (less species) by which this occurrence was identified.",
	    "This is often a genus, but may be a higher taxon.",
	{ output => 'genus_reso', com_name => 'rst' },
	    "The resolution of this taxonomic name, i.e. C<sensu lato> or C<aff.>",
	{ output => 'subgenus_name', com_name => 'idf' },
	    "The subgenus name (if any) by which this occurrence was identified",
	{ output => 'subgenus_reso', com_name => 'rsf' },
	    "The resolution of the subgenus name, i.e. C<informal> or C<n. subgen.>",
	{ output => 'species_name', com_name => 'ids' },
	    "The species name (if any) by which this occurrence was identified",
	{ output => 'species_reso', com_name => 'rss' },
	    "The resolution of the species name, i.e. C<sensu lato> or C<n. sp.>");
    
    $ds->define_block('1.1:occs:genus' =>
	{ select => ['o.genus_name', 'o.subgenus_name',
		     'pl.genus', 'pl.genus_no', 'pl.subgenus', 'pl.subgenus_no'],
	  tables => ['t', 'pl'] },
	{ output => 'subgenus', com_name => 'sgl' },
	    "The name of the genus in which this occurrence is classified",
	{ output => 'subgenus_no', com_name => 'sgn' },
	    "The identifier of the genus in which this occurrence is classified",
	{ output => 'genus', com_name => 'gnl' },
	    "The name of the genus in which this occurrence is classified",
	{ output => 'genus_no', com_name => 'gnn' },
	    "The identifier of the genus in which this occurrence is classified");
    
    $ds->define_block('1.1:occs:phylo' =>
	{ select => ['ph.family', 'ph.family_no', 'ph.order', 'ph.order_no',
		     'ph.class', 'ph.class_no', 'ph.phylum', 'ph.phylum_no',
		     'pl.genus', 'pl.genus_no'],
	  tables => ['ph', 'pl', 't'] },
	{ output => 'subgenus', com_name => 'sgl', not_block => '1.1:occs:genus' },
	    "The name of the genus in which this occurrence is classified",
	{ output => 'subgenus_no', com_name => 'sgn', not_block => '1.1:occs:genus' },
	    "The identifier of the genus in which this occurrence is classified",
	{ output => 'genus', com_name => 'gnl', not_block => '1.1:occs:genus' },
	    "The name of the genus in which this occurrence is classified",
	{ output => 'genus_no', com_name => 'gnn', not_block => '1.1:occs:genus' },
	    "The identifier of the genus in which this occurrence is classified",
	{ output => 'family', com_name => 'fml' },
	    "The name of the family in which this occurrence is classified",
	{ output => 'family_no', com_name => 'fmn' },
	    "The identifier of the family in which this occurrence is classified",
	{ output => 'order', com_name => 'odl' },
	    "The name of the order in which this occurrence is classified",
	{ output => 'order_no', com_name => 'odn' },
	    "The identifier of the order in which this occurrence is classified",
	{ output => 'class', com_name => 'cll' },
	    "The name of the class in which this occurrence is classified",
	{ output => 'class_no', com_name => 'cln' },
	    "The identifier of the class in which this occurrence is classified",
	{ output => 'phylum', com_name => 'phl' },
	    "The name of the phylum in which this occurrence is classified",
	{ output => 'phylum_no', com_name => 'phn' },
	    "The identifier of the phylum in which this occurrence is classified");
    
    $ds->define_block('1.1:occs:geo' =>
	{ select => ['c.lat', 'c.lng'], tables => 'c' },
        { output => 'lng', dwc_name => 'decimalLongitude', com_name => 'lng' },
	    "The longitude at which the occurrence was found (in degrees)",
        { output => 'lat', dwc_name => 'decimalLatitude', com_name => 'lat' },
	    "The latitude at which the occurrence was found (in degrees)");
    
    $ds->define_block('1.1:occs:abund' =>
	{ select => ['oc.abund_unit', 'oc.abund_value'], tables => ['oc'] },
	{ output => 'abund_value', com_name => 'abv' },
	    "The abundance of this occurrence within its containing collection",
	{ output => 'abund_unit', com_name => 'abu' },
	    "The unit in which this abundance is expressed");
    
    # Then define parameter rulesets to validate the parameters passed to the
    # operations implemented by this class.
    
    $ds->define_set('1.1:occs:order' =>
	{ value => 'earlyage' },
	    "Results are ordered chronologically by early age bound, oldest to youngest unless you add C<.asc>",
	{ value => 'earlyage.asc', undocumented => 1 },
	{ value => 'earlyage.desc', undocumented => 1 },
	{ value => 'lateage' },
	    "Results are ordered chronologically by late age bound, oldest to youngest unless you add C<.asc>",
	{ value => 'lateage.asc', undocumented => 1 },
	{ value => 'lateage.desc', undocumented => 1 },
	{ value => 'agespan' },
	    "Results are ordered based on the difference between the early and late age bounds, starting",
	    "with occurrences with the smallest spread (most precise temporal resolution) unless you add C<.desc>",
	{ value => 'agespan.asc', undocumented => 1 },
	{ value => 'agespan.desc', undocumented => 1 },
	{ value => 'taxon' },
	    "Results are ordered hierarchically by taxonomic identification.",
	    "The order of sibling taxa is arbitrary, but children will follow immediately",
	    "after parents.",
	{ value => 'taxon.asc', undocumented => 1 },
	{ value => 'taxon.desc', undocumented => 1 },
	{ value => 'reso' },
	    "Results are ordered according to the taxonomic rank to which they are resolved.  Unless",
	    "you add C<.desc>, this would start with subspecies, species, genus, ...",
	{ value => 'reso.asc', undocumented => 1 },
	{ value => 'reso.desc', undocumented => 1 },
	{ value => 'formation' },
	    "Results are ordered by the geological formation in which they were found, sorted alphabetically.",
	{ value => 'formation.asc', undocumented => 1 },
	{ value => 'formation.desc', undocumented => 1 },
	{ value => 'geogroup' },
	    "Results are ordered by the geological group in which they were found, sorted alphabetically.",
	{ value => 'geogroup.asc', undocumented => 1 },
	{ value => 'geogroup.desc', undocumented => 1 },
	{ value => 'member' },
	    "Results are ordered by the geological member in which they were found, sorted alphabetically.",
	{ value => 'member.asc', undocumented => 1 },
	{ value => 'member.desc', undocumented => 1 },
	# [Changed by Claude under the guidance of Michael McClennen: data1.1 rework. This
	# order is not supported by the data1.2 code.]
	{ value => 'plate' },
	    "This order is no longer supported, and is ignored with a warning.",
	{ value => 'plate.asc', undocumented => 1 },
	{ value => 'plate.desc', undocumented => 1 },
	{ value => 'created' },
	    "Results are ordered by the date the record was created, most recent first",
	    "unless you add C<.asc>.",
	{ value => 'created.asc', undocumented => 1 },
	{ value => 'created.desc', undocumented => 1 },
	{ value => 'modified' },
	    "Results are ordered by the date the record was last modified",
	    "most recent first unless you add C<.asc>",
	{ value => 'modified.asc', undocumented => 1 },
	{ value => 'modified.desc', undocumented => 1 });
    
    $ds->define_ruleset('1.1:occs:specifier' =>
	{ param => 'id', valid => POS_VALUE, alias => 'occ_id' },
	    "The identifier of the occurrence you wish to retrieve (REQUIRED)");
    
    $ds->define_ruleset('1.1:occs:selector' =>
	{ param => 'id', valid => POS_VALUE, list => ',', alias => 'occ_id' },
	    "A comma-separated list of occurrence identifiers.",
	{ param => 'coll_id', valid => POS_VALUE, list => ',' },
	    "A comma-separated list of collection identifiers.  All occurrences associated with",
	    "the specified collections are returned, provided they satisfy the other parameters",
	    "given with this request.");
    
    $ds->define_ruleset('1.1:occs:display' =>
	"You can use the following parameters to select what information you wish to retrieve,",
	"and the order in which you wish to get the records:",
	{ optional => 'SPECIAL(show)', list => q{,},
	  valid => $ds->valid_set('1.1:occs:basic_map') },
	    "This parameter is used to select additional information to be returned",
	    "along with the basic record for each occurrence.  Its value should be",
	    "one or more of the following, separated by commas:",
	    $ds->document_set('1.1:occs:basic_map'),
	{ optional => 'order', valid => '1.1:occs:order', split => ',', no_set_doc => 1 },
	    "Specifies the order in which the results are returned.  You can specify multiple values",
	    "separated by commas, and each value may be appended with C<.asc> or C<.desc>.  Accepted values are:",
	    $ds->document_set('1.1:occs:order'),
	    "If no order is specified, results are sorted by occurrence identifier.",
	{ ignore => 'level' });
    
    $ds->define_ruleset('1.1:occs:single' => 
	"The following parameter selects a record to retrieve:",
    	{ require => '1.1:occs:specifier', 
	  error => "you must specify an occurrence identifier, either in the URL or with the 'id' parameter" },
	">>You may also use the following parameter to specify what information you wish to retrieve:",
    	{ optional => 'SPECIAL(show)', valid => '1.1:occs:basic_map' },
    	{ allow => '1.1:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request");
    
    $ds->define_ruleset('1.1:occs:list' => 
	"You can use the following parameters if you wish to retrieve information about",
	"a known list of occurrences or collections, or to filter a known list against",
	"other criteria such as location or time.",
	"Only the records which match the other parameters that you specify will be returned.",
	{ allow => '1.1:occs:selector' },
        ">>The following parameters can be used to query for occurrences by a variety of criteria.",
	"Except as noted below, you may use these in any combination.",
	"These same parameters can all be used to select either occurrences, collections, or associated references or taxa.",
	{ allow => '1.1:main_selector' },
	{ allow => '1.1:common:select_crmod' },
	{ allow => '1.1:common:select_ent' },
	{ require_any => ['1.1:occs:selector', '1.1:main_selector',
			  '1.1:common:select_crmod', '1.1:common:select_ent'] },
	{ allow => '1.1:occs:display' },
	{ allow => '1.1:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request");
    
    $ds->define_ruleset('1.1:occs:refs' =>
	"You can use the following parameters if you wish to retrieve the references associated",
	"with a known list of occurrences or collections, or to filter a known list against",
	"other criteria such as location or time.",
	"Only the records which match the other parameters that you specify will be returned.",
	{ allow => '1.1:occs:selector' },
        ">>The following parameters can be used to retrieve the references associated with occurrences",
	"selected by a variety of criteria.  Except as noted below, you may use these in any combination.",
	"These same parameters can all be used to select either occurrences, collections, or associated references or taxa.",
	{ allow => '1.1:main_selector' },
	{ allow => '1.1:common:select_crmod' },
	{ allow => '1.1:common:select_ent' },
	{ require_any => ['1.1:occs:selector', '1.1:main_selector',
			  '1.1:common:select_crmod', '1.1:common:select_ent'] },
	"You can also specify any of the following parameters:",
	{ allow => '1.1:refs:filter' },
	{ allow => '1.1:refs:display' },
	{ allow => '1.1:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request");

    $ds->define_ruleset('1.1:occs:taxa' =>
	"You can use the following parameters if you wish to retrieve the taxa associated",
	"with a known list of occurrences or collections, or to filter a known list against",
	"other criteria such as location or time.",
	"Only the records which match the other parameters that you specify will be returned.",
	{ allow => '1.1:occs:selector' },
        "The following parameters can be used to retrieve the taxa associated with a specified set of occurrences,",
	"selected by a variety of criteria.  Except as noted below, you may use these in any combination.",
	"These same parameters can all be used to select either occurrences, collections, or associated references or taxa.",
	{ allow => '1.1:main_selector' },
	{ allow => '1.1:common:select_crmod' },
	{ allow => '1.1:common:select_ent' },
	{ require_any => ['1.1:occs:selector', '1.1:main_selector',
			  '1.1:common:select_crmod', '1.1:common:select_ent'] },
	"The following parameters select the particular set of results that should be returned:",
	{ allow => '1.1:taxa:summary_selector' },
	{ allow => '1.1:taxa:occ_filter' },
	{ allow => '1.1:taxa:display' },
	{ allow => '1.1:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request",
	">>If the parameter C<order> is not specified, the results are sorted alphabetically by",
	"taxonomic name.");    
}


# list_occs_v12 ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Answer
# occs/list by running the data1.2 operation occs/list, then converting each record into
# the one the data1.1 output blocks expect.

sub list_occs_v12 {
    
    my ($request) = @_;
    
    my $valid = $request->{valid};
    
    my %params = ( extids => 'no', show => $request->v12_occs_show );
    
    $request->v12_occs_selection(\%params);
    
    # Translate the order. Data1.1 uses only the first term, and sorts by occurrence
    # number if none is given. Data1.2 has no order by plate.
    
    my %ORDER_MAP = ( taxon => 'hierarchy', earlyage => 'max_ma', lateage => 'min_ma' );
    
    my ($order) = $request->clean_param_list('order');
    
    if ( $order && $order =~ /^plate/ )
    {
	$request->add_warning("The order 'plate' is not supported, and was ignored");
	$order = '';
    }
    
    elsif ( $order && $order =~ /^(\w+)(.*)/ )
    {
	$order = ($ORDER_MAP{$1} || $1) . $2;
    }
    
    $params{order} = $order || 'id';
    
    PB1::Translate::v12_special_params($request, \%params);
    
    my $r2 = PB1::Translate::v12_list_execute($request, 'occs/list.json', \%params) or return;
    
    PB1::Translate::v12_take_result($request, $r2, sub {
	my ($request, $record) = @_;
	v12_occurrence_record($record);
    });
    
    return 1;
}


# v12_occs_selection ( params )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Add to the
# hash $params the data1.2 counterparts of the data1.1 parameters that select
# occurrences, for occs/list, occs/refs and occs/taxa. The dates and people select
# occurrences.

sub v12_occs_selection {
    
    my ($request, $params) = @_;
    
    my %ID_MAP = ( id => 'occ_id', coll_id => 'coll_id' );
    
    PB1::CollectionData::v12_main_selection($request, $params, 'occs', \%ID_MAP);
}


# refs_occs_v12 ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Answer
# occs/refs by running the data1.2 operation occs/refs, which selects the references
# from which the selected occurrences were entered, as data1.1 did.

sub refs_occs_v12 {
    
    my ($request) = @_;
    
    my %params = ( extids => 'no', ref_type => 'occs' );
    
    $request->v12_occs_selection(\%params);
    
    PB1::Translate::v12_refs_params($request, \%params);
    PB1::Translate::v12_special_params($request, \%params);
    
    my $r2 = PB1::Translate::v12_list_execute($request, 'occs/refs.json', \%params) or return;
    
    PB1::Translate::v12_take_refs($request, $r2, 'keep comments');
    
    return 1;
}


# taxa_occs_v12 ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Answer
# occs/taxa, which groups the selected occurrences by the value of 'rank' and returns a
# taxon record for each group, with the number of occurrences in 'associated_records'.
# For a taxonomic rank, the data1.2 operation occs/taxa does this. The ranks 'ident',
# 'exact', 'taxon' and 'synonym' have no data1.2 counterpart, so v12_occs_taxa_grouped
# groups the occurrences itself.

sub taxa_occs_v12 {
    
    my ($request) = @_;
    
    my $rank = $request->clean_param('rank') || 'ident';
    
    return $request->v12_occs_taxa_grouped($rank)
	if $rank =~ /^(ident|exact|taxon|synonym)$/;
    
    my %params = ( extids => 'no', rank => $rank,
		   show => $request->v12_taxa_show('class,classext,subcounts,parent') );
    
    $request->v12_occs_selection(\%params);
    
    my $extant = $request->clean_param('extant');
    $params{extant} = $extant if defined $extant && $extant ne '';
    
    PB1::Translate::v12_special_params($request, \%params);
    
    my $r2 = PB1::Translate::v12_list_execute($request, 'occs/taxa.json', \%params) or return;
    
    my $entname = $request->has_block('entname');
    
    PB1::Translate::v12_take_result($request, $r2, sub {
	my ($request, $r) = @_;
	
	return unless $r->{orig_no} && $r->{orig_no} =~ /^\d+$/;
	
	PB2::CommonData::process_entnames($r2, $r) if $entname;
	$request->v12_taxon_record($r);
	$r->{associated_records} = $r->{n_occs};
    });
    
    # Data1.1 gave one record, with only the count, for all the occurrences that have no
    # taxon at this rank. Data1.2 reports some of them as unknown taxa, with identifiers
    # such as 'NF6', and leaves out those identified at a higher rank. So the unknown taxa
    # are replaced by one record, whose count is the number of occurrences selected less
    # those counted under a taxon. It comes first, as the empty name did in data1.1.
    
    if ( ref $request->{main_result} eq 'ARRAY' )
    {
	my @known = grep { $_->{orig_no} && $_->{orig_no} =~ /^\d+$/ } @{$request->{main_result}};
	my $counted = 0;
	$counted += $_->{n_occs} || 0 foreach @known;
	
	my %cparams = ( extids => 'no', limit => 0, rowcount => 1 );
	$request->v12_occs_selection(\%cparams);
	
	my $c2 = PB1::Translate::v12_list_execute($request, 'occs/list.json', \%cparams);
	my $total = $c2 ? $c2->{result_count} || 0 : 0;
	
	unshift @known, { associated_records => $total - $counted } if $total > $counted;
	
	$request->{main_result} = \@known;
	$request->{result_count} = scalar(@known) if defined $request->{result_count};
    }
    
    return 1;
}


# v12_occs_taxa_grouped ( rank )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Answer
# occs/taxa for the ranks 'ident' (the identified name, without qualifiers), 'exact'
# (with them), 'taxon' (the matched taxon) and 'synonym' (its senior synonym), as the
# data1.1 SQL did. The occurrences are fetched with data1.2 occs/list and grouped here,
# and the taxa of the groups are fetched with data1.2 taxa/list. For 'ident' and 'exact',
# the taxon of a group is the senior synonym of the matched taxon of its occurrences.

sub v12_occs_taxa_grouped {
    
    my ($request, $rank) = @_;
    
    # Fetch the selected occurrences, with the fields needed to group them.
    
    my %oparams = ( extids => 'no', show => 'ident,seniorname', limit => 'all' );
    
    $request->v12_occs_selection(\%oparams);
    
    my $o2 = PB1::Translate::v12_list_execute($request, 'occs/list.json', \%oparams) or return;
    
    my @occs = @{$o2->{main_result} || []};
    
    if ( my $sth = $o2->{main_sth} )
    {
	while ( my $o = $sth->fetchrow_hashref )
	{
	    push @occs, $o;
	}
    }
    
    # Group them, counting the distinct occurrences in each group.
    
    my (@keys, %occs, %taxon_no, %name_match);
    
    foreach my $o ( @occs )
    {
	my ($key, $taxon_no);
	
	if ( $rank eq 'taxon' )
	{
	    $key = $taxon_no = $o->{orig_no};
	}
	
	elsif ( $rank eq 'synonym' )
	{
	    $key = $taxon_no = $o->{senior_no};
	}
	
	else
	{
	    $key = v12_ident_name($o, $rank eq 'exact');
	    $taxon_no = $o->{senior_no};
	}
	
	next unless defined $key && $key ne '';
	
	push @keys, $key unless $occs{$key};
	$occs{$key}{$o->{occurrence_no}} = 1;
	
	# If the occurrences of a group have different taxa, use the first one whose name
	# is that of the group. Data1.1 took whichever came first in its query.
	
	if ( ! defined $taxon_no{$key} || defined $o->{senior_name} &&
	     $o->{senior_name} eq $key && ! $name_match{$key} )
	{
	    $taxon_no{$key} = $taxon_no;
	    $name_match{$key} = 1 if defined $o->{senior_name} && $o->{senior_name} eq $key;
	}
    }
    
    # Fetch the taxa. The blocks needed for the order are added to those requested. If
    # 'extant' is given, the groups whose taxon does not match are left out.
    
    my @order = $request->v12_occs_taxa_order;
    my %need = map { $_->[3] ? ($_->[3] => 1) : () } @order;
    my $show = join(',', $request->v12_taxa_show('class,classext,subcounts,parent'),
		    sort keys %need);
    
    my %taxa;
    my %seen_no;
    my @taxon_nos = grep { $_ && ! $seen_no{$_}++ } map { $taxon_no{$_} } @keys;
    
    my $extant = $request->clean_param('extant');
    my $filtered = defined $extant && $extant ne '';
    my $t2;
    
    if ( @taxon_nos )
    {
	my %tparams = ( extids => 'no', taxon_id => join(',', @taxon_nos), rel => 'current',
			taxon_status => 'all', limit => 'all', show => $show );
	$tparams{extant} = $extant if $filtered;
	
	$t2 = PB1::Translate::v12_execute($request, 'taxa/list.json', \%tparams);
	
	foreach my $t ( @{$t2->{main_result} || []} )
	{
	    $taxa{$t->{orig_no}} = $t;
	}
	
	if ( my $sth = $t2->{main_sth} )
	{
	    while ( my $t = $sth->fetchrow_hashref )
	    {
		$taxa{$t->{orig_no}} = $t;
	    }
	}
    }
    
    # Make a record for each group.
    
    my @result;
    
    foreach my $key ( @keys )
    {
	my $t = $taxon_no{$key} ? $taxa{$taxon_no{$key}} : undef;
	
	next if $filtered && ! $t;
	
	my $r = $t ? { %$t } : { };
	
	$r->{taxon_name} = $key if $rank eq 'ident' || $rank eq 'exact';
	$r->{associated_records} = scalar(keys %{$occs{$key}});
	
	push @result, $r;
    }
    
    # Sort them. The default order is by name.
    
    @order = ( [ 'taxon_name', 'str', 'asc' ] ) unless @order;
    
    @result = sort { v12_compare_records($a, $b, \@order) } @result;
    
    # Give the result. The output stage applies the limit and offset, and counts the
    # records found. Each record is converted just before it is output.
    
    my $entname = $request->has_block('entname');
    
    $request->{main_result} = \@result;
    
    $request->{hook_enabled}{before_record_hook} = [ sub {
	my ($request, $r) = @_;
	return unless $r->{orig_no};
	PB2::CommonData::process_entnames($t2, $r) if $entname;
	$request->v12_taxon_record($r);
    } ];
    
    return 1;
}


# v12_ident_name ( occurrence, exact )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Return the
# name by which data1.1 occs/taxa grouped an occurrence: the genus, subgenus and species
# names, and with $exact the qualifiers too. As in the data1.1 SQL (concat_ws), empty
# parts are kept and undefined ones left out.

sub v12_ident_name {
    
    my ($o, $exact) = @_;
    
    my $sub = $o->{subgenus_name};
    my @parts;
    
    if ( $exact )
    {
	my $subgenus = defined $sub && $sub ne '' ?
	    '(' . join(' ', grep { defined } $sub, $o->{subgenus_reso}) . ')' : undef;
	
	@parts = ( $o->{genus_name}, $o->{genus_reso}, $subgenus, $o->{species_name},
		   $o->{species_reso} );
    }
    
    else
    {
	@parts = ( $o->{genus_name}, (defined $sub && $sub ne '' ? "($sub)" : undef),
		   $o->{species_name} );
    }
    
    return join(' ', grep { defined } @parts);
}


# v12_occs_taxa_order ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Translate
# the 'order' terms of occs/taxa, as data1.1 interpreted them, into a list of [ field,
# type, direction, block ], where block is the data1.2 block that supplies the field.

sub v12_occs_taxa_order {
    
    my ($request) = @_;
    
    my %TERM = ( hierarchy => [ 'lft', 'num', 'asc' ],
		 name => [ 'taxon_name', 'str', 'asc' ],
		 pubyr => [ 'pubyr', 'num', 'asc', 'attr' ],
		 created => [ 'created', 'str', 'asc', 'crmod' ],
		 modified => [ 'modified', 'str', 'asc', 'crmod' ],
		 firstapp => [ 'firstapp_ea', 'num', 'desc', 'app' ],
		 lastapp => [ 'lastapp_la', 'num', 'desc', 'app' ],
		 agespan => [ 'agespan', 'num', 'asc', 'app' ],
		 size => [ 'taxon_size', 'num', 'desc', 'size' ],
		 extant_size => [ 'extant_size', 'num', 'desc', 'size' ],
		 extant => [ 'is_extant', 'num', 'asc' ],
		 n_occs => [ 'n_occs', 'num', 'desc' ],
		 rank => [ 'associated_records', 'num', 'desc' ] );
    
    my @order;
    
    foreach my $term ( $request->clean_param_list('order') )
    {
	my ($name, $dir) = $term =~ /^(\w+)(?:[.](asc|desc))?$/;
	
	if ( $name && $TERM{$name} )
	{
	    my ($field, $type, $default, $block) = @{$TERM{$name}};
	    push @order, [ $field, $type, $dir || $default, $block ];
	}
	
	else
	{
	    $request->add_warning("unrecognized order option '$term'");
	}
    }
    
    return @order;
}


# v12_compare_records ( a, b, order )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Compare two
# records according to the list of order terms made by v12_occs_taxa_order. As in SQL,
# an empty value sorts first in ascending order.

sub v12_compare_records {
    
    my ($r1, $r2, $order) = @_;
    
    foreach my $o ( @$order )
    {
	my ($field, $type, $dir) = @$o;
	
	my ($x, $y) = $field eq 'agespan' ?
	    map { defined $_->{firstapp_ea} && defined $_->{lastapp_la} ?
		      $_->{firstapp_ea} - $_->{lastapp_la} : undef } ($r1, $r2)
		: ($r1->{$field}, $r2->{$field});
	
	my $c = ! defined $x ? (defined $y ? -1 : 0)
	      : ! defined $y ? 1
	      : $type eq 'num' ? $x <=> $y
	      : lc $x cmp lc $y;
	
	$c = -$c if $dir eq 'desc';
	
	return $c if $c;
    }
    
    return 0;
}


# get_occs_v12 ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Answer
# occs/single by running the data1.2 operation occs/single, then converting its record
# into the one the data1.1 output blocks expect.
# An identifier that is not found gives an empty result, as in data1.1.

sub get_occs_v12 {
    
    my ($request) = @_;
    
    my %params = ( extids => 'no', show => $request->v12_occs_show,
		   occ_id => $request->clean_param('id') );
    
    my $r2 = PB1::Translate::v12_list_execute($request, 'occs/single.json', \%params) or return;
    
    $request->{main_record} = v12_occurrence_record($r2->{main_record}) if $r2->{main_record};
    
    return 1;
}


# v12_occs_show ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Translate
# the 'show' values of this request into data1.2 ones, for occs/list and occs/single.
# The block 'ident' is always included, because the data1.1 basic block builds the
# identified name from its parts, and so is the undocumented block 'seniorname', which
# selects the data1.1 'matched' taxon.

sub v12_occs_show {
    
    my ($request) = @_;
    
    my %SHOW_MAP = ( coords => 'coords', attr => 'refattr', ident => 'ident',
		     phylo => 'classext', genus => 'genus,classext', loc => 'loc',
		     paleoloc => 'paleoloc', prot => 'prot', time => 'time', strat => 'strat',
		     stratext => 'stratext', lith => 'lith', lithext => 'lithext',
		     abund => 'abund', geo => 'geo', rem => 'coll', ref => 'ref',
		     ent => 'ent', entname => 'entname', crmod => 'crmod' );
    
    my @show = ('ident', 'seniorname');
    
    foreach my $v ( $request->clean_param_list('show') )
    {
	push @show, $SHOW_MAP{$v} if $SHOW_MAP{$v};
    }
    
    return join(',', @show);
}


# v12_occurrence_record ( record )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Convert a
# raw occurrence record from data1.2 into the one the data1.1 output blocks expect. Most
# fields already have the data1.1 names. The identified name is left empty, so that the
# data1.1 basic block builds it from its parts, in the data1.1 form. The data1.1
# 'matched' taxon is the current spelling of the senior synonym of the identified taxon
# (or of the taxon itself), from the data1.2 block 'seniorname'. The data1.1 block 'attr'
# builds the attribution from the fields 'a_*'.

sub v12_occurrence_record {
    
    my ($r) = @_;
    
    # The rank is left empty: the data1.1 basic block derives it from the name as
    # written, while the data1.2 rank is that of the taxon the name was matched to.
    
    $r->{taxon_no} = $r->{identified_no};
    $r->{matched_no} = $r->{senior_spelling};
    $r->{matched_name} = $r->{senior_name};
    $r->{matched_rank} = $r->{senior_rank};
    
    $r->{r_editors} //= $r->{r_editor};
    
    if ( defined $r->{r_al1} )
    {
	$r->{"a_$_"} = $r->{"r_$_"} foreach qw(ai1 al1 ai2 al2 oa pubyr);
    }
    
    return $r;
}


# process_basic_record ( )
# 
# If the taxonomic name stored in the occurrence record is not linked in to
# the taxonomic hierarchy, construct it using the genus_name, genus_reso,
# species_name and species_reso fields.  Also figure out the taxonomic rank if
# possible.

sub process_basic_record {
    
    my ($request, $record) = @_;
    
    # If the taxonomic name field is empty, try to construct one.  Build this
    # in two versions: with and without the 'reso' fields.
    
    unless ( $record->{taxon_name} )
    {
	my $taxon_name = $record->{genus_name} || 'UNKNOWN';
	$taxon_name .= " $record->{genus_reso}" if $record->{genus_reso};
	my $taxon_base = $record->{genus_name} || 'UNKNOWN';
	
	if ( $record->{subgenus_name} )
	{
	    $taxon_name .= " ($record->{subgenus_name}";
	    $taxon_name .= " $record->{subgenus_reso}" if $record->{subgenus_reso};
	    $taxon_name .= ")";
	    $taxon_base .= " ($record->{subgenus_name})";
	}
	
	if ( $record->{species_name} )
	{
	    $taxon_name .= " $record->{species_name}";
	    $taxon_name .= " $record->{species_reso}" if $record->{species_reso};
	    $taxon_base .= " $record->{species_name}" if $record->{species_name} !~ /\.$/;
	}
	
	$record->{taxon_name} = $taxon_name;
	$record->{taxon_base} = $taxon_base;
	
	# If we don't have a taxon number, set the genus and subgenus name (if
	# one was given).
	
	unless ( $record->{taxon_no} )
	{
	    $record->{genus} ||= $record->{genus_name};
	    $record->{subgenus} ||= $record->{genus_name} . " (" . $record->{subgenus_name} . ")"
		if $record->{subgenus_name};
	}
    }
    
    # If the taxonomic rank field is empty, try to determine one.
    
    unless ( $record->{taxon_rank} )
    {
	if ( defined $record->{species_name} && $record->{species_name} =~ qr{[a-z]$} )
	{
	    $record->{taxon_rank} = 3;
	}
	
	elsif ( defined $record->{subgenus_name} && $record->{subgenus_name} =~ qr{[a-z]$} )
	{
	    $record->{taxon_rank} = 4;
	}
	
	elsif ( defined $record->{genus_name} && defined $record->{matched_name} && 
		$record->{genus_name} eq $record->{matched_name} )
	{
	    $record->{taxon_rank} = $record->{matched_rank};
	}
    }
}

1;
