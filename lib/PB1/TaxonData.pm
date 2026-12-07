#
# TaxonData
# 
# A class that returns information from the PaleoDB database about a single
# taxon or a category of taxa.
# 
# [Changed by Claude under the guidance of Michael McClennen: data1.1 rework. The
# operations run the data1.2 code, so the old query code, the commented-out code and
# the definitions of the removed operations taxa/match, taxa/icon and taxa/list_images
# were removed.]
# 
# Author: Michael McClennen

use strict;

package PB1::TaxonData;

use HTTP::Validate qw(:validators);
use Carp qw(carp croak);

use TaxonDefs qw(%TAXON_RANK %RANK_STRING);
use PB1::Translate;		# [Added by Claude under the guidance of Michael McClennen]

use Moo::Role;


our (@REQUIRES_ROLE) = qw(PB1::CommonData PB1::ReferenceData);


# This routine is called by the data service in order to initialize this
# class.

sub initialize {
    
    my ($class, $ds) = @_;
    
    # First define an output map to specify which output blocks are going to
    # be used to generate output from the operations defined in this class.
    
    $ds->define_output_map('1.1:taxa:output_map' =>
	{ value => 'attr', maps_to => '1.1:taxa:attr' },
	    "The attribution of this taxon (author and year)",
	{ value => 'app', maps_to => '1.1:taxa:app' },
	    "The age of first and last appearance of this taxon from the occurrences",
	    "recorded in this database",
	{ value => 'size', maps_to => '1.1:taxa:size' },
	    "The number of subtaxa appearing in this database",
	{ value => 'phylo', maps_to => '1.1:taxa:phylo' },
	    "The classification of this taxon: kingdom, phylum, class, order, family.",
	    "This information is also included in the C<nav> block, so do not specify both at once.",
	{ value => 'nav', maps_to => '1.1:taxa:nav' },
	    "Additional information for the PBDB Navigator taxon browser.",
	    "This block should only be selected in conjunction with the JSON format.",
	{ value => 'img', maps_to => '1.1:taxa:img' },
	    "The identifier of the image (if any) associated with this taxon.",
	    "These images are sourced from L<phylopic.org>.",
	{ value => 'ent', maps_to => '1.1:taxa:ent' },
	    "The identifiers of the people who authorized, entered and modified this record",
	{ value => 'entname', maps_to => '1.1:taxa:entname' },
	    "The names of the people who authorized, entered and modified this record",
        { value => 'crmod', maps_to => '1.1:taxa:crmod' },
	    "The C<created> and C<modified> timestamps for the collection record");
    
    # Now define all of the output blocks that were not defined elsewhere.
    
    $ds->define_block('1.1:taxa:basic' =>
	{ select => 'link' },
	{ output => 'taxon_no', dwc_name => 'taxonID', com_name => 'oid' },
	    "A positive integer that uniquely identifies this taxonomic name",
	{ output => 'orig_no', com_name => 'gid' },
	    "A positive integer that uniquely identifies the taxonomic concept",
	{ output => 'record_type', com_name => 'typ', com_value => 'txn', 
	  dwc_value => 'Taxon', value => 'taxon' },
	    "The type of this record.  By vocabulary:", "=over",
	    "=item pbdb", "taxon", "=item com", "txn", "=item dwc", "Taxon", "=back",
	{ output => 'associated_records', com_name => 'rct' },
	    "The number of records (occurrences, references, etc. depending upon which URL path you used) associated with this taxonomic name",
	{ set => 'rank', if_vocab => 'pbdb,dwc', lookup => \%RANK_STRING },
	{ output => 'rank', dwc_name => 'taxonRank', com_name => 'rnk' },
	    "The rank of this taxon, ranging from subspecies up to kingdom",
	{ output => 'taxon_name', dwc_name => 'scientificName', com_name => 'nam' },
	    "The scientific name of this taxon",
	{ output => 'common_name', dwc_name => 'vernacularName', com_name => 'nm2' },
	    "The common (vernacular) name of this taxon, if any",
	{ set => 'attribution', if_field => 'a_al1', from => '*', 
	  code => \&PB1::CommonData::generateAttribution },
	{ output => 'attribution', if_block => 'attr', 
	  dwc_name => 'scientificNameAuthorship', com_name => 'att' },
	    "The attribution (author and year) of this taxonomic name",
	{ output => 'pubyr', if_block => 'attr', 
	  dwc_name => 'namePublishedInYear', com_name => 'pby' },
	    "The year in which this name was published",
	{ output => 'status', com_name => 'sta' },
	    "The taxonomic status of this name",
	{ output => 'parent_no', dwc_name => 'parentNameUsageID', com_name => 'par' }, 
	    "The identifier of the parent taxonomic concept, if any",
	{ output => 'synonym_no', dwc_name => 'acceptedNameUsageID', pbdb_name => 'senior_no', 
	  com_name => 'snr', dedup => 'orig_no' },
	    "The identifier of the senior synonym of this taxonomic concept, if any",
	{ output => 'reference_no', com_name => 'rid', show_as_list => 1 },
	    "A list of identifiers indicating the source document(s) from which this name was entered.",
	{ output => 'is_extant', com_name => 'ext', dwc_name => 'isExtant' },
	    "True if this taxon is extant on earth today, false if not, not present if unrecorded");
    
    $ds->define_block('1.1:taxa:attr' =>
	{ select => 'attr' });
    
    $ds->define_block('1.1:taxa:size' =>
	{ select => 'size' },
	{ output => 'size', com_name => 'siz' },
	    "The total number of taxa in the database that are contained within this taxon, including itself",
	{ output => 'extant_size', com_name => 'exs' },
	    "The total number of extant taxa in the database that are contained within this taxon, including itself");
    
    $ds->define_block('1.1:taxa:app' =>
	{ select => 'app' },
	{ output => 'firstapp_ea', com_name => 'fea', dwc_name => 'firstAppearanceEarlyAge', 
	  if_block => 'app' },
	    "The early age bound for the first appearance of this taxon in the database",
	{ output => 'firstapp_la', com_name => 'fla', dwc_name => 'firstAppearanceLateAge', 
	  if_block => 'app' }, 
	    "The late age bound for the first appearance of this taxon in the database",
	{ output => 'lastapp_ea', com_name => 'lea', dwc_name => 'lastAppearanceEarlyAge',
	  if_block => 'app' },
	    "The early age bound for the last appearance of this taxon in the database",
	{ output => 'lastapp_la', com_name => 'lla', dwc_name => 'lastAppearanceLateAge',
	  if_block => 'app' }, 
	    "The late age bound for the last appearance of this taxon in the database");
    
    $ds->define_block('1.1:taxa:subtaxon' =>
	{ output => 'taxon_no', com_name => 'oid', dwc_name => 'taxonID' },
	{ output => 'orig_no', com_name => 'gid' },
	{ output => 'record_type', com_name => 'typ', com_value => 'txn' },
	{ output => 'taxon_rank', com_name => 'rnk', dwc_name => 'taxonRank' },
	{ output => 'taxon_name', com_name => 'nam', dwc_name => 'scientificName' },
	{ output => 'synonym_no', com_name => 'snr', pbdb_name => 'senior_no', 
	  dwc_name => 'acceptedNameUsageID', dedup => 'orig_no' },
	{ output => 'size', com_name => 'siz' },
	{ output => 'extant_size', com_name => 'exs' },
	{ output => 'firstapp_ea', com_name => 'fea' });
    
    $ds->define_block('1.1:taxa:phylo' =>
	{ select => 'phylo' },
	{ output => 'kingdom', com_name => 'kgl' },
	    "The name of the kingdom in which this taxon occurs",
	{ output => 'phylum', com_name => 'phl' },
	    "The name of the phylum in which this taxon occurs",
	{ output => 'class', com_name => 'cll' },
	    "The name of the class in which this taxon occurs",
	{ output => 'order', com_name => 'odl' },
	    "The name of the order in which this taxon occurs",
	{ output => 'family', com_name => 'fml' },
	    "The name of the family in which this taxon occurs");
    
    $ds->define_block('1.1:taxa:nav' =>
	{ select => ['link', 'parent', 'phylo', 'counts'] },
	{ output => 'parent_name', com_name => 'prl', dwc_name => 'parentNameUsage' },
	    "The name of the parent taxonomic concept, if any",
	{ output => 'parent_rank', com_name => 'prr' },
	    "The rank of the parent taxonomic concept, if any",
	{ output => 'parent_txn', com_name => 'prt', sub_record => '1.1:taxa:subtaxon' },
	{ output => 'kingdom_no', com_name => 'kgn' },
	    "The identifier of the kingdom in which this taxon occurs",
	{ output => 'kingdom', com_name => 'kgl' },
	    "The name of the kingdom in which this taxon occurs",
	{ output => 'kingdom_txn', com_name => 'kgt', sub_record => '1.1:taxa:subtaxon' },
	{ output => 'phylum_no', com_name => 'phn' },
	    "The identifier of the phylum in which this taxon occurs",
	{ output => 'phylum', com_name => 'phl' },
	    "The name of the phylum in which this taxon occurs",
	{ output => 'phylum_txn', com_name => 'pht', sub_record => '1.1:taxa:subtaxon' },
	{ output => 'phylum_count', com_name => 'phc' },
	    "The number of phyla within this taxon",
	{ output => 'class_no', com_name => 'cln' },
	    "The identifier of the class in which this taxon occurs",
	{ output => 'class', com_name => 'cll' },
	    "The name of the class in which this taxon occurs",
	{ output => 'class_txn', com_name => 'clt', sub_record => '1.1:taxa:subtaxon' },
	{ output => 'class_count', com_name => 'clc' },
	    "The number of classes within this taxon",
	{ output => 'order_no', com_name => 'odn' },
	    "The identifier of the order in which this taxon occurs",
	{ output => 'order', com_name => 'odl' },
	    "The name of the order in which this taxon occurs",
	{ output => 'order_txn', com_name => 'odt', sub_record => '1.1:taxa:subtaxon' },
	{ output => 'order_count', com_name => 'odc' },
	    "The number of orders within this taxon",
	{ output => 'family_no', com_name => 'fmn' },
	    "The identifier of the family in which this taxon occurs",
	{ output => 'family', com_name => 'fml' },
	    "The name of the family in which this taxon occurs",
	{ output => 'family_txn', com_name => 'fmt', sub_record => '1.1:taxa:subtaxon' },
	{ output => 'family_count', com_name => 'fmc' },
	    "The number of families within this taxon",
	{ output => 'genus_count', com_name => 'gnc' },
	    "The number of genera within this taxon",
    
	{ output => 'children', com_name => 'chl', sub_record => '1.1:taxa:subtaxon' },
	    "The immediate children of this taxonomic concept, if any",
	{ output => 'phylum_list', com_name => 'phs', sub_record => '1.1:taxa:subtaxon' },
	    "A list of the phyla within this taxonomic concept",
	{ output => 'class_list', com_name => 'cls', sub_record => '1.1:taxa:subtaxon' },
	    "A list of the classes within this taxonomic concept",
	{ output => 'order_list', com_name => 'ods', sub_record => '1.1:taxa:subtaxon' },
	    "A list of the orders within this taxonomic concept",
	{ output => 'family_list', com_name => 'fms', sub_record => '1.1:taxa:subtaxon' },
	    "A list of the families within this taxonomic concept",
	{ output => 'genus_list', com_name => 'gns', sub_record => '1.1:taxa:subtaxon' },
	    "A list of the genera within this taxonomic concept",
	{ output => 'subgenus_list', com_name => 'sgs', sub_record => '1.1:taxa:subtaxon' },
	    "A list of the subgenera within this taxonomic concept",
	{ output => 'species_list', com_name => 'sps', sub_record => '1.1:taxa:subtaxon' },
	    "A list of the species within this taxonomic concept",
 	{ output => 'subspecies_list', com_name => 'sss', sub_record => '1.1:taxa:subtaxon' },
	    "A list of the subspecies within this taxonomic concept");
    
    $ds->define_block('1.1:taxa:img' =>
	{ select => 'img' },
	{ output => 'image_no', com_name => 'img' },
	# [Changed by Claude under the guidance of Michael McClennen: the operation taxa/icon
	# is no longer available.]
    	    "If this value is non-zero, you can use it to construct image URLs",
	    "using L<taxa/thumb|node:taxa/thumb>.");
    
    $ds->define_block('1.1:taxa:crmod' =>
	{ select => 'created' },
	{ output => 'created', com_name => 'dcr' },
	  "The date and time at which this record was created.",
	{ output => 'modified', com_name => 'dmd' },
	  "The date and time at which this record was last modified.");
    
    $ds->define_block('1.1:taxa:ent' =>
	{ select => 'person' },
	{ output => 'authorizer_no', com_name => 'ati', if_block => 'ent,entname' },
	    "The identifier of the person who authorized the entry of this record",
	{ output => 'enterer_no', com_name => 'eni', if_block => 'ent,entname' },
	    "The identifier of the person who actually entered this record.",
	{ output => 'modifier_no', com_name => 'mdi', if_block => 'ent,entname' },
	    "The identifier of the person who last modified this record, if it has been modified.");
    
    $ds->define_block('1.1:taxa:entname' =>
	{ select => 'person' },
	{ output => 'authorizer_name', pbdb_name => 'authorizer', com_name => 'ath' },
	    "The name of the person who authorized the entry of this record",
	{ output => 'enterer_name', pbdb_name => 'enterer', com_name => 'ent' },
	    "The name of the person who actually entered this record",
	{ output => 'modifier_name', pbdb_name => 'modifier', com_name => 'mdf' },
	    "The name of the person who last modified this record, if it has been modified.");
    
    $ds->define_block('1.1:taxa:auto' =>
	{ output => 'taxon_no', dwc_name => 'taxonID', com_name => 'oid' },
	    "A positive integer that uniquely identifies this taxonomic name",
	{ output => 'record_type', com_name => 'typ', com_value => 'txn', dwc_value => 'Taxon', value => 'taxon' },
	    "The type of this object: {value} for a taxonomic name",
	{ set => 'taxon_rank', if_vocab => 'com', lookup => \%TAXON_RANK },
	{ output => 'taxon_rank', dwc_name => 'taxonRank', com_name => 'rnk' },
	    "The taxonomic rank of this name",
	{ output => 'taxon_name', dwc_name => 'scientificName', com_name => 'nam' },
	    "The scientific name of this taxon",
	{ output => 'misspelling', com_name => 'msp' },
	    "If this name is marked as a misspelling, then this field will be included with the value '1'",
	{ output => 'n_occs', com_name => 'noc' },
	    "The number of occurrences of this taxon in the database");
    
    $ds->define_block('1.1:taxa:imagedata' =>
	{ select => [ 'image_no', 'uid', 'modified', 'credit', 'license' ] },
	{ output => 'image_no', com_name => 'oid' },
	    "A unique identifier for this image, generated locally by this database",
	{ output => 'type', value => 'image', com_name => 'typ', com_value => 'img' },
	    "The type of this record: 'img' for an image",
	# [Changed by Claude under the guidance of Michael McClennen: the operation
	# taxa/list_images, the only one that gave the next two fields, is no longer
	# available. A final "!" hides a field from the documentation.]
	{ output => 'taxon_no', com_name => 'tid' },
	    "The identifier of the taxon with which this image is associated.  This",
	    "field will only appear in results generated by L<taxa/list_images|node:taxa/list_images>.",
	    "!",
	{ output => 'taxon_name', com_name => 'tna' },
	    "The taxonomic name with which this image is associated.  This field",
	    "will only appear in results generated by L<taxa/list_images|node:taxa/list_images>.",
	    "!",
	{ output => 'uid', com_name => 'uid' },
	    "A unique identifier for this image generated by phylopic.org",
	{ output => 'modified', com_name => 'dmd' },
	    "The date and time at which this image was last modified on phylopic.org",
	{ output => 'credit', com_name => 'crd' },
	    "The name to which this image should be credited if used",
	{ output => 'license', com_name => 'lic' },
	    "A URL giving the license terms under which this image may be used");
    
    # Finally, we define some rulesets to specify the parameters accepted by
    # the operations defined in this class.
    
    $ds->define_ruleset('1.1:taxa:specifier' => 
	{ param => 'name', valid => \&PB1::TaxonData::validNameSpec, 
	  alias => 'taxon_name' },
	    "Return information about the most fundamental taxonomic name matching this string.",
	    "The C<%> and C<_> characters may be used as wildcards.",
	{ param => 'id', valid => POS_VALUE, 
	  alias => 'taxon_id' },
	    "Return information about the taxonomic name corresponding to this identifier.",
	{ at_most_one => ['name', 'id'] },
	    "You may not specify both C<name> and C<id> in the same query.");
    
    $ds->define_set('1.1:taxa:rel' =>
	{ value => 'self' },
	    "Select just the base taxon or taxa themselves.  This is the default.",
	{ value => 'synonyms' },
	    "Select all synonyms of the base taxon or taxa.",
	{ value => 'children' },
	    "Select the taxa immediately contained within the base taxon or taxa.",
	{ value => 'all_children' },
	    "Select all taxa contained within the base taxon or taxa.",
	{ value => 'parents' },
	    "Select the immediate containing taxa of the base taxon or taxa.",
	{ value => 'all_parents' },
	    "Select all taxa that contain the base taxon or taxa.",
	{ value => 'common_ancestor' },
	    "Select the most specific taxon that contains all of the base taxa",
	{ value => 'all_taxa' },
	    "Select all of the taxa in the database.  In this case you do not have",
	    "to specify C<name> or C<id>.  Use with caution, because the maximum",
	    "data set returned may be as much as 80 MB.");
    
    $ds->define_set('1.1:taxa:status' =>
	{ value => 'valid' },
	    "Select only taxonomically valid names",
	{ value => 'senior' },
	    "Select only taxonomically valid names that are not junior synonyms",
	{ value => 'invalid' },
	    "Select only taxonomically invalid names, e.g. nomina dubia",
	{ value => 'all' },
	    "Select all taxonomic names matching the other specified criteria");
    
    $ds->define_set('1.1:taxa:refselect' =>
	{ value => 'authority' },
	    "Select only the references associated with the authority records for these taxa",
	{ value => 'classification' },
	    "Select only the references associated with the classification opinions for these taxa",
	{ value => 'both' },
	    "Select the references associated with both the authority records and the classification",
	    "opinions for these taxa",
	{ value => 'opinions' },
	    "Select the references associated with all opinions on these taxa",
	{ value => 'all' },
	    "Select the references associated with both the authority records and all opinions on",
	    "these taxa");
    
    $ds->define_set('1.1:taxa:refspelling' =>
	{ value => 'current' },
	    "Select only the references associated with the currently accepted spelling of each taxonomic name",
	{ value => 'all' },
	    "Select the references associated with all spellings of each taxonomic name");
    
    $ds->define_set('1.1:taxa:summary_rank' =>
	{ value => 'ident' },
	    "Group occurrences together by their taxonomic identification, ignoring modifiers.",
	    "This is the default.",
	{ value => 'exact' },
	    "Group occurrences together by their exact taxonomic identification, including",
	    "modifiers such as 'sensu lato' or 'n. sp.'.",
	">If you choose any of the following values, then all occurrences whose identified",
	"taxon has not been entered into this database will be skipped.",
	{ value => 'taxon' },
	    "Group occurrences together if they are identified as belonging to the same taxon,",
	    "ignoring synonymy.",
	{ value => 'synonym' },
	    "Group occurrences together if they are identified as belonging to synonymous taxa.",
	    "All of the following options also take synonymy into account.",
	{ value => 'species' },
	    "Group occurrences together if they are identified as belonging to the same species",
	{ value => 'genus' },
	    "Group occurrences together if they are identified as belonging to the same genus",
	{ value => 'family' },
	    "Group occurrences together if they are identified as belonging to the same family",
	{ value => 'order' },
	    "Group occurrences together if they are identified as belonging to the same order",
	{ value => 'class' },
	    "Group occurrences together if they are identified as belonging to the same class",
	{ value => 'phylum' },
	    "Group occurrences together if they are identified as belonging to the same phylum",
	{ value => 'kingdom' },
	    "Group occurrences together if they are identified as belonging to the same kingdom");
    
    $ds->define_set('1.1:taxa:order' =>
	{ value => 'hierarchy' },
	    "Results are ordered hierarchically by taxonomic identification.",
	    "The order of sibling taxa is arbitrary, but children will always follow",
	    "after parents.  This is the default.",
	{ value => 'hierarchy.asc', undocumented => 1 },
	{ value => 'hierarchy.desc', undocumented => 1 },
	{ value => 'name' },
	    "Results are ordered alphabetically by taxon name.",
	{ value => 'name.asc', undocumented => 1 },
    	{ value => 'name.desc', undocumented => 1 },
	{ value => 'firstapp' },
	    "Results are ordered chronologically by first appearance, oldest to youngest unless you add C<.asc>",
	{ value => 'firstapp.asc', undocumented => 1 },
	{ value => 'firstapp.desc', undocumented => 1 },
	{ value => 'lastapp' },
	    "Results are ordered chronologically by last appearance, oldest to youngest unless you add C<.asc>",
	{ value => 'lastapp.asc', undocumented => 1 },
	{ value => 'lastapp.desc', undocumented => 1 },
	{ value => 'agespan' },
	    "Results are ordered based on the difference between the first and last appearances, starting",
	    "with occurrences with the smallest spread (most precise temporal resolution) unless you add C<.desc>",
	{ value => 'agespan.asc', undocumented => 1 },
	{ value => 'agespan.desc', undocumented => 1 },
	{ value => 'n_occs' },
	    "Results are ordered by the number of fossil occurrences of this taxon entered in this database,",
	    "largest to smallest unless you add C<.asc>",
	{ value => 'n_occs.asc', undocumented => 1 },
	{ value => 'n_occs.desc', undocumented => 1 },
	{ value => 'size' },
	    "Results are ordered by the number of contained subtaxa, largest to smallest unless you add C<.asc>",
	{ value => 'size.asc', undocumented => 1 },
	{ value => 'size.desc', undocumented => 1 },
	{ value => 'extant_size' },
	    "Results are ordered by the number of extant subtaxa, largest to smallest unless you add C<.asc>",
	{ value => 'extant_size.asc', undocumented => 1 },
	{ value => 'extant_size.desc', undocumented => 1 },
	{ value => 'extant' },
	    "Results are ordered by whether or not the taxon is extant, with extant ones first unless you add C<.asc>",
	{ value => 'extant.asc', undocumented => 1 },
	{ value => 'extant.desc', undocumented => 1 },
	{ value => 'created' },
	    "Results are ordered by the date the record was created, most recent first",
	    "unless you add C<.asc>.",
	{ value => 'created.asc', undocumented => 1 },
	{ value => 'created.desc', undocumented => 1 },
	{ value => 'modified' },
	    "Results are ordered by the date the record was last modified",
	    "most recent first unless you add C<.asc>",
	{ value => 'modified.asc', undocumented => 1 },
	{ value => 'modified.desc', undocumented => 1 },
	{ value => 'rank' },
	    "Results are ordered by the number of associated records, highest first unless you add C<.asc>.",
	    "This is only useful when querying for taxa associated with occurrences, etc.",
	{ value => 'rank.asc', undocumented => 1 },
	{ value => 'rank.desc', undocumented => 1 });
    
    $ds->define_ruleset('1.1:taxa:selector' =>
	"The following parameters are used to select the base set of taxonomic names to return.",
	"If you wish to download the entire taxonomy, use C<rel=all_taxa> and see also the",
	"L<limit|node:special#limit> parameter.",
	{ param => 'name', valid => \&PB1::TaxonData::validNameSpec, list => ',', 
	  alias => 'taxon_name' },
	    "Select the all taxa matching each of the specified name(s).",
	    "To specify more than one, separate them by commas.",
	    "The C<%> character may be used as a wildcard.",
	{ param => 'base_name', valid => \&PB1::TaxonData::validNameSpec, list => ',' },
	    "Selects all taxa matching each of the specified name(s), plus",
	    "all of their subtaxa.  Equivalent to specifying C<rel=all_children>.",
	{ param => 'id', valid => POS_VALUE, list => ',' },
	    "Selects the taxa corresponding to the specified identifier(s).",
	    "You may specify more than one, separated by commas.",
	{ param => 'base_id', valid => POS_VALUE, list => ',' },
	    "Selects all taxa corresponding to the specified identifier(s), plus",
	    "all of their subtaxa.  Equivalent to specifying C<rel=all_children>.",
	# [Changed by Claude under the guidance of Michael McClennen: data1.1 rework. This
	# parameter made no difference in data1.1, and is now ignored.]
	{ optional => 'exact', valid => FLAG_VALUE },
	    "This parameter is no longer supported, and is ignored.",
	">The following parameters indicate which related taxonomic names to return:",
	{ param => 'rel', valid => '1.1:taxa:rel', default => 'self' },
	    "Indicates which taxa are to be selected.  Accepted values include:",
	{ param => 'status', valid => '1.1:taxa:status', default => 'valid' },
	    "Return only names that have the specified status.  Accepted values include:");
    
    $ds->define_ruleset('1.1:taxa:filter' => 
	"The following parameters further filter the list of return values:",
	{ optional => 'rank', valid => \&PB1::TaxonData::validRankSpec },
	    "Return only taxonomic names at the specified rank, e.g. C<genus>.",
	{ optional => 'extant', valid => BOOLEAN_VALUE },
	    "Return only extant or non-extant taxa.",
	    "Accepted values are: C<yes>, C<no>, C<1>, C<0>, C<true>, C<false>.",
	{ optional => 'depth', valid => POS_VALUE },
	    "Return only taxa no more than the specified number of levels above or",
	     "below the base taxa in the hierarchy");
    
    $ds->define_ruleset('1.1:taxa:occ_filter' =>
	{ optional => 'extant', valid => BOOLEAN_VALUE },
	    "Return only extant or non-extant taxa.",
	    "Accepted values are: C<yes>, C<no>, C<1>, C<0>, C<true>, C<false>.");
    
    $ds->define_ruleset('1.1:taxa:summary_selector' => 
	{ optional => 'rank', valid => '1.1:taxa:summary_rank', alias => 'summary_rank',
	  default => 'ident' },
	    "Summarize the results by grouping them as follows:");
    
    $ds->define_ruleset('1.1:taxa:display' => 
	"The following parameter indicates which information should be returned about each resulting name:",
	{ optional => 'show', valid => '1.1:taxa:output_map', list => ','},
	    "This parameter is used to select additional information to be returned",
	    "along with the basic record for each taxon.  Its value should be",
	    "one or more of the following, separated by commas:",
	{ optional => 'order', valid => '1.1:taxa:order', split => ',' },
	    "Specifies the order in which the results are returned.  You can specify multiple values",
	    "separated by commas, and each value may be appended with C<.asc> or C<.desc>.  Accepted values are:");
    
    $ds->define_ruleset('1.1:taxa:single' => 
	{ require => '1.1:taxa:specifier',
	  error => "you must specify either 'name' or 'id'" },
	{ allow => '1.1:taxa:display' }, 
	{ allow => '1.1:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request.");
    
    $ds->define_ruleset('1.1:taxa:list' => 
	{ require => '1.1:taxa:selector',
	  error => "you must specify either of 'name', 'id'" },
	{ allow => '1.1:taxa:filter' },
	{ allow => '1.1:taxa:display' }, 
	{ allow => '1.1:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request.");
    
    $ds->define_ruleset('1.1:taxa:refs' =>
	">You can use the following parameters if you wish to retrieve the references associated",
	"with a specified list of taxa.",
	"Only the records which also match the other parameters that you specify will be returned.",
	{ allow => '1.1:taxa:selector' },
	{ allow => '1.1:common:select_crmod' },
	{ allow => '1.1:common:select_ent' },
	{ require_any => ['1.1:taxa:selector', 
			  '1.1:common:select_crmod', '1.1:common:select_ent'] },
	">You can also specify any of the following parameters:",
	{ optional => 'select', valid => '1.1:taxa:refselect' },
	    "You can use this parameter to specify which kinds of references to retrieve.",
	    "The accepted values include:",
	{ optional => 'spelling', valid => '1.1:taxa:refspelling' },
	    "You can use this parameter to specify which variants of the matching taxonomic name(s) to retrieve.",
	    "The accepted values include:",
	{ allow => '1.1:refs:filter' },
	{ allow => '1.1:refs:display' },
	{ allow => '1.1:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request.",
	">If the parameter C<order> is not specified, the results are sorted alphabetically by",
	"the name of the primary author.");
    
    $ds->define_ruleset('1.1:taxa:auto' =>
	{ param => 'name', valid => ANY_VALUE, alias => 'taxon_name' },
	    "A partial name or prefix.  It must have at least 3 significant characters, and may include both a genus",
	    "(possibly abbreviated) and a species.  Examples:\n    t. rex, tyra, rex", 
	{ allow => '1.1:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request.");
    
    $ds->define_ruleset('1.1:taxa:thumb' =>
	{ param => 'id', valid => POS_VALUE },
	    "A positive number identifying a taxon image",
	{ optional => 'SPECIAL(save)' },
	{ ignore => 'splat' });
}


# get_v12 ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Answer
# taxa/single by running the data1.2 operation taxa/single, then converting its record
# into the one the data1.1 output blocks expect.

sub get_v12 {
    
    my ($request) = @_;
    
    my $r2 = $request->v12_get_taxon or return;
    
    my $r = $r2->{main_record};
    
    PB2::CommonData::process_entnames($r2, $r) if $request->has_block('entname');
    
    $request->{main_record} = $request->v12_taxon_record($r);
    
    return 1;
}


# v12_taxon_record ( record )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Convert a
# raw taxon record from the data1.2 operation taxa/single into the record that the
# data1.1 output blocks expect. The raw values already have the form data1.1 used
# (numeric ranks, '1' for extant, decimals as stored), so only names differ.

sub v12_taxon_record {
    
    my ($request, $r) = @_;
    
    # The fields that data1.1 names differently.
    
    $r->{rank} = $r->{taxon_rank};
    $r->{size} = $r->{taxon_size};
    $r->{attribution} = $r->{taxon_attr};
    
    # In data1.1, 'parent_no' is the immediate parent, which may be a junior synonym.
    
    $r->{parent_no} = $r->{immpar_no} // $r->{senpar_no};
    
    # In data1.1, 'senior_no' is given only for junior synonyms and replaced names. In
    # data1.2, 'accepted_no' also links an invalid name to the taxon that contains it.
    
    $r->{synonym_no} = $r->{accepted_no}
	if $r->{status} && $r->{status} =~ qr{ synonym \s of | replaced \s by }xs;
    
    if ( $request->has_block('entname') )
    {
	$r->{authorizer_name} = $r->{authorizer};
	$r->{enterer_name} = $r->{enterer};
	$r->{modifier_name} = $r->{modifier};
    }
    
    # The 'nav' block: the parent's rank is a name, and the counts of subtaxa have
    # different names.
    
    if ( $request->has_block('nav') )
    {
	$r->{parent_name} = $r->{senpar_name} if defined $r->{senpar_name};
	$r->{parent_rank} = $RANK_STRING{$r->{senpar_rank}} if $r->{senpar_rank};
	$r->{phylum_count} = $r->{n_phyla};
	$r->{class_count} = $r->{n_classes};
	$r->{order_count} = $r->{n_orders};
	$r->{family_count} = $r->{n_families};
	$r->{genus_count} = $r->{n_genera};
	
	foreach my $f ( qw(parent_txn kingdom_txn phylum_txn class_txn order_txn family_txn) )
	{
	    $r->{$f} = v12_subtaxon($r->{$f}) if ref $r->{$f};
	}
	
	foreach my $f ( qw(children phylum_list class_list order_list family_list genus_list
			   subgenus_list species_list subspecies_list) )
	{
	    $r->{$f} = [ map { v12_subtaxon($_) } @{$r->{$f}} ] if ref $r->{$f} eq 'ARRAY';
	}
    }
    
    return $r;
}


# v12_subtaxon ( record )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Convert a
# data1.2 subtaxon record (from the 'nav' block) into a data1.1 one, in which the rank
# is a name.

sub v12_subtaxon {
    
    my ($s) = @_;
    
    return { taxon_no => $s->{taxon_no}, orig_no => $s->{orig_no},
	     taxon_rank => $RANK_STRING{$s->{taxon_rank}} // $s->{taxon_rank},
	     taxon_name => $s->{taxon_name}, synonym_no => $s->{accepted_no},
	     size => $s->{taxon_size}, extant_size => $s->{extant_size},
	     firstapp_ea => $s->{firstapp_ea} };
}


# v12_taxa_show ( nav )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Translate
# the 'show' values of this request into data1.2 ones. Values that are not valid in
# data1.1 have already been dropped, with a warning, by the parameter validation. The
# common name is part of the data1.1 basic block. The argument gives the data1.2 values
# for the data1.1 'nav' block, which differ between taxa/single and taxa/list.

sub v12_taxa_show {
    
    my ($request, $nav) = @_;
    
    my %SHOW_MAP = ( attr => 'attr', app => 'app', size => 'size', phylo => 'class',
		     nav => $nav, img => 'img', ent => 'ent', entname => 'entname',
		     crmod => 'crmod' );
    
    my @show = ('common');
    
    foreach my $v ( $request->clean_param_list('show') )
    {
	push @show, $SHOW_MAP{$v} if $SHOW_MAP{$v};
    }
    
    return join(',', @show);
}


# v12_get_taxon ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Translate the
# parameters of this taxa/single request, and run the data1.2 operation taxa/single on
# the senior synonym of the specified taxon, as data1.1 always did. Return the data1.2
# request object, or nothing if the taxon was not found.

sub v12_get_taxon {
    
    my ($request) = @_;
    
    my $valid = $request->{valid};
    my %params = ( extids => 'no', show => $request->v12_taxa_show('nav') );
    
    # Look up the taxon by identifier or by name. Data1.1 returns an empty result
    # rather than a 404 error if nothing is found.
    
    if ( my $id = $valid->value('id') )
    {
	$params{taxon_id} = $id;
    }
    
    elsif ( defined( my $name = $valid->value('name') ) )
    {
	$params{taxon_name} = $name;
    }
    
    else
    {
	return;
    }
    
    my $r2 = eval { PB1::Translate::v12_execute($request, 'taxa/single.json', \%params) };
    
    if ( my $error = $@ )
    {
	return if ref $error && $error->{code} && $error->{code} eq '404';
	die $error;
    }
    
    my $r = $r2->{main_record} || return;
    
    # If this is not the accepted name of the senior synonym, fetch that instead.
    
    if ( $r->{accepted_no} && $r->{accepted_no} ne $r->{orig_no} ||
	 $params{taxon_name} && $r->{spelling_no} && $r->{taxon_no} ne $r->{spelling_no} )
    {
	delete $params{taxon_name};
	$params{taxon_id} = $r->{accepted_no} || $r->{orig_no};
	
	$r2 = PB1::Translate::v12_execute($request, 'taxa/single.json', \%params);
    }
    
    return $r2;
}


# list_v12 ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Answer
# taxa/list by running the data1.2 operation taxa/list, then converting each record into
# the one the data1.1 output blocks expect.

sub list_v12 {
    
    my ($request) = @_;
    
    my $valid = $request->{valid};
    
    # Data1.2 has no 'nav' block for lists. The data1.1 one gives the parent, the
    # classification, and the counts of subtaxa, without the lists of subtaxa.
    
    my %params = ( extids => 'no',
		   show => $request->v12_taxa_show('class,classext,subcounts,parent') );
    
    my $rel = $request->v12_taxa_selection(\%params) or return;
    
    foreach my $p ( qw(rank extant depth) )
    {
	my $v = $valid->value($p);
	$params{$p} = $v if defined $v && $v ne '';
    }
    
    # Translate the order. Data1.1 uses only the first term, and sorts by size if
    # none is given.
    
    my ($order) = $request->clean_param_list('order');
    $order ||= 'size.desc';
    $order =~ s/^extant_size/extsize/;
    $params{order} = $order;
    
    PB1::Translate::v12_special_params($request, \%params);
    
    # Run the data1.2 operation, and take over its result. Each record is converted
    # just before it is output.
    
    my $r2 = PB1::Translate::v12_list_execute($request, 'taxa/list.json', \%params) or return;
    
    my $entname = $request->has_block('entname');
    
    PB1::Translate::v12_take_result($request, $r2, sub {
	my ($request, $record) = @_;
	PB2::CommonData::process_entnames($r2, $record) if $entname;
	$request->v12_taxon_record($record);
    });
    
    # Data1.1 left the root of the tree ('Life') out of the parents.
    
    if ( $rel eq 'all_parents' && ref $request->{main_result} eq 'ARRAY' )
    {
	$request->{main_result} = [ grep { ! ($_->{status} && $_->{status} eq 'root') }
				    @{$request->{main_result}} ];
    }
    
    return 1;
}


# refs_v12 ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Answer
# taxa/refs by running the data1.2 operation taxa/refs, then converting each record into
# the one the data1.1 output blocks expect.

sub refs_v12 {
    
    my ($request) = @_;
    
    my $valid = $request->{valid};
    
    my %params = ( extids => 'no' );
    
    $request->v12_taxa_selection(\%params) or return;
    
    # Translate the kinds of references to select. The data1.1 default is the authority
    # and classification references. Data1.1 'opinions' are those not used for
    # classification as well as those that are.
    
    my %SELECT_MAP = ( authority => 'auth', classification => 'class', opinions => 'ops',
		       both => 'auth,class', all => 'auth,class,ops' );
    
    my $select = $valid->value('select') || 'both';
    $params{ref_type} = $SELECT_MAP{$select} || 'auth,class';
    $params{variant} = 'all' if ($valid->value('spelling') || '') eq 'all';
    
    PB1::Translate::v12_refs_params($request, \%params);
    PB1::Translate::v12_special_params($request, \%params);
    
    my $r2 = PB1::Translate::v12_list_execute($request, 'taxa/refs.json', \%params) or return;
    
    PB1::Translate::v12_take_refs($request, $r2);
    
    return 1;
}


# auto_v12 ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Answer
# taxa/auto by running the data1.2 operation taxa/auto. The records have the same fields,
# except that data1.1 gives the rank as a name in the pbdb vocabulary.

sub auto_v12 {
    
    my ($request) = @_;
    
    my %params = ( name => $request->clean_param('name') );
    
    PB1::Translate::v12_special_params($request, \%params);
    
    my $r2 = PB1::Translate::v12_list_execute($request, 'taxa/auto.json', \%params) or return;
    
    PB1::Translate::v12_take_result($request, $r2, sub {
	my ($request, $record) = @_;
	$record->{taxon_rank} = $RANK_STRING{$record->{taxon_rank}} // $record->{taxon_rank};
    });
    
    return 1;
}


# thumb_v12 ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Answer
# taxa/thumb by running the data1.2 operation taxa/thumb in the same format. The PNG
# format gives the image itself. An identifier that is not found gives a 404 error with
# PNG and an empty result with the other formats, as in data1.1.

sub thumb_v12 {
    
    my ($request) = @_;
    
    my $format = $request->output_format;
    my %params = ( id => $request->clean_param('id'), extids => 'no' );
    
    my $r2 = eval { PB1::Translate::v12_execute($request, "taxa/thumb.$format", \%params) };
    
    if ( my $error = $@ )
    {
	return if $format ne 'png' && ref $error && $error->{code} && $error->{code} eq '404';
	die $error;
    }
    
    $request->{main_data} = $r2->{main_data} if defined $r2->{main_data};
    $request->{main_record} = $r2->{main_record} if $r2->{main_record};
    
    if ( my $r = $request->{main_record} )
    {
	$r->{type} = 'image';
    }
    
    return 1;
}


# v12_taxa_selection ( params )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Translate
# the data1.1 parameters that select taxa into data1.2 ones, adding them to the hash
# $params. Return the data1.1 relationship, or nothing if no taxa were specified.
# 
# The parameters 'base_name' and 'base_id' imply 'rel=all_children'. With 'rel=self',
# the default, a name is moved to its current spelling but not to its senior synonym.
# The parameter 'exact' made no difference in data1.1, so it is ignored. The default
# status in data1.1 is 'valid'.

sub v12_taxa_selection {
    
    my ($request, $params) = @_;
    
    my $valid = $request->{valid};
    
    my %REL_MAP = ( self => 'current', synonyms => 'synonyms', children => 'children',
		    all_children => 'all_children', parents => 'parent',
		    all_parents => 'all_parents', common_ancestor => 'common' );
    
    my $rel = $valid->value('rel') || 'self';
    
    # The validation turns names and identifiers into lists, which must be passed on as
    # comma-separated values. A list would be taken as a parameter given several times.
    
    my ($name, $id, $base_name, $base_id) =
	map { ref $_ eq 'ARRAY' ? join(',', @$_) : $_ } map { $valid->value($_) }
	    qw(name id base_name base_id);
    
    if ( defined $base_name && $base_name ne '' )
    {
	$params->{base_name} = $base_name;
	$rel = 'all_children';
    }
    
    elsif ( $base_id )
    {
	$params->{base_id} = $base_id;
	$rel = 'all_children';
    }
    
    elsif ( $rel eq 'all_taxa' )
    {
	$params->{all_taxa} = 1;
    }
    
    else
    {
	if ( defined $name && $name ne '' )
	{
	    $params->{taxon_name} = $name;
	}
	
	elsif ( $id )
	{
	    $params->{taxon_id} = $id;
	}
	
	else
	{
	    return;
	}
	
	$params->{rel} = $REL_MAP{$rel};
    }
    
    $params->{taxon_status} = $valid->value('status') || 'valid';
    
    return $rel;
}


# validNameSpec ( name )
# 
# Returns true if the given value is a valid taxonomic name specifier.  We
# allow not only single names, but also lists of names and extra modifiers as
# follows: 
# 
# valid_spec:	name_spec [ , name_spec ... ]
# 
# name_spec:	[ single_name : ] general_name [ < exclude_list > ]
# 
# single_name:	no spaces, but may include wildcards
# 
# general_name: may include up to four components, second component may
#		include parentheses, may include wildcards
# 
# exclude_list:	general_name [ , general_name ]

sub validNameSpec {
    
    my ($value, $context) = @_;
    
    return;	# for now
    
}


sub validRankSpec {
    
    my ($value, $context) = @_;
    
    return;
}


1;
