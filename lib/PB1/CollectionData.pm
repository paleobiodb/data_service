# CollectionData
# 
# A class that returns information from the PaleoDB database about a single
# collection or a category of collections.
# 
# [Changed by Claude under the guidance of Michael McClennen: data1.1 rework. The
# operations run the data1.2 code, so the old query code, the commented-out code and
# the unused block '1.1:colls:ref' were removed.]
# 
# Author: Michael McClennen

use strict;

package PB1::CollectionData;

use HTTP::Validate qw(:validators);

use TableDefs qw($INTERVAL_DATA $SCALE_MAP $INTERVAL_BUFFER);

use Moo::Role;

no warnings 'numeric';


our (@REQUIRES_ROLE) = qw(PB1::CommonData PB1::ReferenceData PB1::ConfigData PB1::ReferenceData);

our (%COUNTRY_NAME, %CONTINENT_NAME);
    

# initialize ( )
# 
# This routine is called once by Web::DataService in order to initialize this
# class.

sub initialize {
    
    my ($class, $ds) = @_;
    
    # Get a list of countries and continents.
    
    foreach my $r ( @$PB1::ConfigData::COUNTRIES )
    {
	$COUNTRY_NAME{$r->{cc}} = $r->{name};
    }
    
    foreach my $r ( @$PB1::ConfigData::CONTINENTS )
    {
	$CONTINENT_NAME{$r->{continent_code}} = $r->{continent_name};
    }
    
    # Define an output map listing the blocks of information that can be
    # returned about collections.
    
    $ds->define_output_map('1.1:colls:basic_map' =>
	{ value => 'bin', maps_to => '1.1:colls:bin' },
	    "The list of geographic clusters to which the collection belongs.",
        { value => 'attr', maps_to => '1.1:colls:attr' },
	    "The attribution of the collection: the author name(s) from",
	    "the primary reference, and the year of publication.",
        { value => 'ref', maps_to => '1.1:refs:primary' },
	    "The primary reference for the collection, as formatted text.",
        { value => 'loc', maps_to => '1.1:colls:loc' },
	    "Additional information about the geographic locality of the collection",
	{ value => 'paleoloc', maps_to => '1.1:colls:paleoloc' },
	    "Information about the paleogeographic locality of the collection,",
	    "evaluated according to the model(s) specified by the parameter C<pgm>.",
	{ value => 'prot', maps_to => '1.1:colls:prot' },
	    "Indicate whether the collection is on protected land",
        { value => 'time', maps_to => '1.1:colls:time' },
	    "Additional information about the temporal locality of the",
	    "collection.",
	{ value => 'strat', maps_to => '1.1:colls:strat' },
	    "Basic information about the stratigraphic context of the collection.",
	{ value => 'stratext', maps_to => '1.1:colls:stratext' },
	    "Detailed information about the stratigraphic context of collection.",
	    "This includes all of the information from C<strat> plus extra fields.",
	{ value => 'lith', maps_to => '1.1:colls:lith' },
	    "Basic information about the lithological context of the collection.",
	{ value => 'lithext', maps_to => '1.1:colls:lithext' },
	    "Detailed information about the lithological context of the collection.",
	    "This includes all of the information from C<lith> plus extra fields.",
	{ value => 'geo', maps_to => '1.1:colls:geo' },
	    "Information about the geological context of the collection",
        { value => 'rem', maps_to => '1.1:colls:rem' },
	    "Any additional remarks that were entered about the collection.",
	{ value => 'ent', maps_to => '1.1:common:ent' },
	    "The identifiers of the people who authorized, entered and modified this record",
	{ value => 'entname', maps_to => '1.1:common:entname' },
	    "The names of the people who authorized, entered and modified this record",
        { value => 'crmod', maps_to => '1.1:common:crmod' },
	    "The C<created> and C<modified> timestamps for the collection record");
    
    # Then a second block for geographic summary clusters.
    
    $ds->define_output_map('1.1:colls:summary_map' =>
        { value => 'ext', maps_to => '1.1:colls:ext' },
	    "Additional information about the geographic extent of each cluster.",
        { value => 'time', maps_to => '1.1:colls:time' },
	  # This block is defined in our parent class, CollectionData.pm
	    "Additional information about the temporal range of the",
	    "cluster.");
    
    # Then define the output blocks which these mention.
    
    $ds->define_block('1.1:colls:basic' =>
      { select => ['c.collection_no', 'cc.collection_name', 'cc.collection_subset', 'cc.formation',
		   'c.lat', 'c.lng', 'cc.latlng_basis as llb', 'cc.latlng_precision as llp',
		   'c.n_occs', 'ei.interval_name as early_interval', 'li.interval_name as late_interval',
		   'c.reference_no', 'group_concat(distinct sr.reference_no) as reference_nos'], 
	tables => ['cc', 'ei', 'li', 'sr'] },
      { output => 'collection_no', dwc_name => 'collectionID', com_name => 'oid' },
	  "A unique identifier for the collection.  For now, these are positive integers,",
	  "but this might change and should B<not be relied on>.",
      { output => 'record_type', value => 'collection', com_name => 'typ', com_value => 'col', 
	dwc_value => 'Occurrence' },
	  "type of this object: 'col' for a collection",
      { output => 'formation', com_name => 'sfm', not_block => 'strat' },
	  "The formation in which the collection was found",
      { output => 'lng', dwc_name => 'decimalLongitude', com_name => 'lng', data_type => 'dec' },
	  "The longitude at which the collection is located (in degrees)",
      { output => 'lat', dwc_name => 'decimalLatitude', com_name => 'lat', data_type => 'dec' },
	  "The latitude at which the collection is located (in degrees)",
      { set => 'llp', from => '*', code => \&generateBasisCode },
      { output => 'llp', com_name => 'prc' },
	  "A two-letter code indicating the basis and precision of the geographic coordinates.",
      { output => 'collection_name', dwc_name => 'collectionCode', com_name => 'nam' },
	  "An arbitrary name which identifies the collection, not necessarily unique",
      { output => 'collection_subset', com_name => 'nm2' },
	  "If the collection is a part of another one, this field specifies which part",
      { output => 'attribution', dwc_name => 'recordedBy', com_name => 'att', if_block => 'attr' },
	  "The attribution (author and year) of the collection",
      { output => 'pubyr', com_name => 'pby', if_block => 'attr', data_type => 'pos' },
	  "The year in which the collection was published",
      { output => 'n_occs', com_name => 'noc', data_type => 'pos' },
	  "The number of occurrences in the collection",
      { output => 'early_interval', com_name => 'oei', pbdb_name => 'early_interval' },
	  "The specific geologic time range associated with the collection (not necessarily a",
	  "standard interval), or the interval that begins the range if C<late_interval> is also given",
      { output => 'late_interval', com_name => 'oli', pbdb_name => 'late_interval', dedup => 'early_interval' },
	  "The interval that ends the specific geologic time range associated with the collection",
      { set => 'reference_no', from => '*', code => \&set_collection_refs },
      { output => 'reference_no', com_name => 'rid', text_join => ', ' },
	  "The identifier(s) of the references from which this data was entered.  For",
	  "now these are positive integers, but this could change and should B<not be relied on>.");
    
    $ds->define_block('1.1:colls:bin' =>
      { output => 'bin_id_1', com_name => 'lv1' },
	  "The identifier of the level-1 cluster in which the collection is located",
      { output => 'bin_id_2', com_name => 'lv2' },
	  "The identifier of the level-2 cluster in which the collection is located",
      # [Changed by Claude under the guidance of Michael McClennen: data1.1 rework. The
      # level numbers were wrong. There are now three cluster levels, so 'lv4' and 'lv5'
      # are always empty, and are not documented (a final "!" hides a field).]
      { output => 'bin_id_3', com_name => 'lv3' },
	  "The identifier of the level-3 cluster in which the collection is located",
      { output => 'bin_id_4', com_name => 'lv4' },
	  "The identifier of the level-4 cluster in which the collection is located", "!",
      { output => 'bin_id_5', com_name => 'lv5' },
	  "The identifier of the level-5 cluster in which the collection is located", "!");

    
    $ds->define_block('1.1:colls:attr' =>
        { select => ['r.author1init as a_ai1', 'r.author1last as a_al1', 'r.author2init as a_ai2', 
	  	     'r.author2last as a_al2', 'r.otherauthors as a_oa', 'r.pubyr as a_pubyr'],
          tables => ['r'] },
        # [Changed by Claude under the guidance of Michael McClennen: the routine is in
        # PB1::CommonData, and is not imported, so every request with 'show=attr' failed.]
        { set => 'attribution', from => '*', code => \&PB1::CommonData::generateAttribution },
        { set => 'pubyr', from => 'a_pubyr' });
    
    $ds->define_block('1.1:colls:loc' =>
      { select => ['c.cc', 'cc.state', 'cc.county', 'cc.geogscale'],
	tables => ['cc'] },
      { output => 'cc', com_name => 'cc2' },
	  "The country in which the collection is located, encoded as",
	  "L<ISO-3166-1 alpha-2|https://en.wikipedia.org/wiki/ISO_3166-1_alpha-2>",
      { output => 'state', com_name => 'sta' },
	  "The state or province in which the collection is located, if known",
      { output => 'county', com_name => 'cny' },
	  "The county or municipal area in which the collection is located, if known",
      { output => 'geogscale', com_name => 'gsc' },
	  "The geographic scale of the collection.");
    
    $ds->define_block('1.1:colls:paleoloc' =>
	{ select => 'PALEOCOORDS' },
	{ output => 'paleomodel', com_name => 'pm1' },
	    "The primary model specified by the parameter C<pgm>.  This",
	    "field will only be included if more than one model is indicated.",
	{ output => 'paleolng', com_name => 'pln', data_type => 'dec' },
	    "The paleolongitude of the collection, evaluated according to the",
	    "primary model indicated by the parameter C<pgm>.",
	{ output => 'paleolat', com_name => 'pla', data_type => 'dec' },
	    "The paleolatitude of the collection, evaluated according to the",
	    "primary model indicated by the parameter C<pgm>.",
	{ output => 'geoplate', com_name => 'gpl' },
	    "The identifier of the geological plate on which the collection lies,",
	    "evaluated according to the primary model indicated by the parameter C<pgm>.",
	    "This might be either a number or a string.",
	{ output => 'paleomodel2', com_name => 'pm2' },
	    "An alternate model specified by the parameter C<pgm>.  This",
	    "field will only be included if more than one model is indicated.",
	    "There may also be C<paleomodel3>, etc.",
	{ output => 'paleolng2', com_name => 'pn2', data_type => 'dec' },
	    "An alternate paleolongitude for the collection, if the C<pgm> parameter",
	    "indicates more than one model.  There may also be C<paleolng3>, etc.",
	{ output => 'paleolat2', com_name => 'pa2', data_type => 'dec' },
	    "An alternate paleolatitude for the collection, if the C<pgm> parameter",
	    "indicates more than one model.  There may also be C<paleolat3>, etc.",
	{ output => 'geoplate2', com_name => 'gp2' },
	    "An alternate geological plate identifier, if the C<pgm> parameter",
	    "indicates more than one model.  There may also be C<geoplate3>, etc.",
	{ output => 'paleomodel3', com_name => 'pm3' }, "! these do not need to be documented separately...",
	{ output => 'paleolng3', com_name => 'pn3' }, "!",
	{ output => 'paleolat3', com_name => 'pa3' }, "!",
	{ output => 'paleomodel4', com_name => 'pm4' }, "!",
	{ output => 'paleolng4', com_name => 'pn4' }, "!",
	{ output => 'paleolat4', com_name => 'pa4' }, "!");
    
    $ds->define_block('1.1:colls:prot' =>
	{ select => ['c.cc', 'c.protected'] },
	{ output => 'cc', com_name => 'cc2', not_block => 'loc' },
	    "The country in which the collection is located, encoded as",
	    "L<ISO-3166-1 alpha-2|https://en.wikipedia.org/wiki/ISO_3166-1_alpha-2>",
	{ output => 'protected', com_name => 'ptd' },
	    "The protected status of the land on which the collection is located, if any");
    
    $ds->define_block('1.1:colls:time' =>
      { select => ['$mt.early_age', '$mt.late_age', 'im.cx_int_no', 'im.early_int_no', 'im.late_int_no'],
	tables => ['im'] },
      { set => '*', code => \&fixTimeOutput },
      { output => 'early_age', com_name => 'eag', data_type => 'dec' },
	  "The early bound of the geologic time range associated with the collection or cluster (in Ma)",
      { output => 'late_age', com_name => 'lag', data_type => 'dec' },
	  "The late bound of the geologic time range associated with the collection or cluster (in Ma)",
      { output => 'cx_int_no', com_name => 'cxi' },
	  "The identifier of the most specific single interval from the selected timescale that",
	  "covers the entire time range associated with the collection or cluster.",
      { output => 'early_int_no', com_name => 'ein' },
	  "The beginning of a range of intervals from the selected timescale that most closely",
	  "brackets the time range associated with the collection or cluster (with C<late_int_no>)",
      { output => 'late_int_no', com_name => 'lin' },
	  "The end of a range of intervals from the selected timescale that most closely brackets",
	  "the time range associated with the collection or cluster (with C<early_int_no>)");
    
    $ds->define_block('1.1:colls:strat' =>
	{ select => ['cc.formation', 'cc.geological_group', 'cc.member'], tables => 'cc' },
	{ output => 'formation', com_name => 'sfm' },
	    "The stratigraphic formation in which the collection is located, if known",
	{ output => 'geological_group', pbdb_name => 'stratgroup', com_name => 'sgr' },
	    "The stratigraphic group in which the collection is located, if known",
	{ output => 'member', com_name => 'smb' },
	    "The stratigraphic member in which the collection is located, if known");
    
    $ds->define_block('1.1:colls:stratext' =>
	{ include => '1.1:colls:strat' },
	{ select => [ qw(cc.zone cc.localsection cc.localbed cc.localorder
		         cc.regionalsection cc.regionalbed cc.regionalorder
		         cc.stratscale cc.stratcomments) ], tables => 'cc' },
	{ output => 'stratscale', com_name => 'ssc' },
	    "The stratigraphic range covered by this collection",
	{ output => 'zone', com_name => 'szn' },
	    "The stratigraphic zone in which the collection is located, if known",
	{ output => 'localsection', com_name => 'sls' },
	    "The local section in which the collection is located, if known",
	{ output => 'localbed', com_name => 'slb' },
	    "The local bed in which the collection is located, if known",
	{ output => 'localorder', com_name => 'slo' },
	    "The order in which local beds were described, if known",
	{ output => 'regionalsection', com_name => 'srs' },
	    "The regional section in which the collection is located, if known",
	{ output => 'regionalbed', com_name => 'srb' },
	    "The regional bed in which the collection is located, if known",
	{ output => 'regionalorder', com_name => 'sro' },
	    "The order in which regional beds were described, if known",
	{ output => 'stratcomments', com_name => 'scm' },
	    "Additional comments about the stratigraphic context of the collection, if any");
    
    $ds->define_block('1.1:colls:lith' =>
	{ select => [ qw(cc.lithdescript cc.lithification cc.minor_lithology cc.lithology1
			 cc.lithification2 cc.minor_lithology2 cc.lithology2) ], tables => 'cc' },
	{ output => 'lithdescript', com_name => 'ldc' },
	    "Detailed description of the collection site in terms of lithology",
	{ output => 'lithology1', com_name => 'lt1' },
	    "The first lithology described for the collection site; the database can",
	    "represent up to two different lithologies per collection",
	{ output => 'lithadj', pbdb_name => 'lithadj1', com_name => 'la1', if_block => 'lithext' },
	    "Adjective(s) describing the first lithology",
	{ output => 'lithification', pbdb_name => 'lithification1', com_name => 'lf1' },
	    "Lithification state of the first lithology described for the site",
	{ output => 'minor_lithology', pbdb_name => 'minor_lithology1', com_name => 'lm1' },
	    "Minor lithology associated with the first lithology described for the site",
	{ output => 'fossilsfrom1', com_name => 'ff1', if_block => 'lithext' },
	    "Whether or not fossils were taken from the first described lithology",
	{ output => 'lithology2', com_name => 'lt2' },
	    "The second lithology described for the collection site, if any",
	{ output => 'lithadj2', com_name => 'la2', if_block => 'lithext' },
	    "Adjective(s) describing the second lithology, if any",
	{ output => 'lithification2', com_name => 'lf2' },
	    "Lithification state of the second lithology described for the site.  See above for values.",
	{ output => 'minor_lithology2', com_name => 'lm2' },
	    "Minor lithology associated with the second lithology described for the site, if any",
	{ output => 'fossilsfrom2', com_name => 'ff2', if_block => 'lithext' },
	    "Whether or not fossils were taken from the second described lithology");
    
    $ds->define_block('1.1:colls:lithext' =>
	{ select => [ qw(cc.lithadj cc.fossilsfrom1 cc.lithadj2 cc.fossilsfrom2) ], tables => 'cc' },
	{ include => '1.1:colls:lith' });
    
    $ds->define_block('1.1:colls:geo' =>
	{ select => [ qw(cc.environment cc.tectonic_setting cc.geology_comments) ], tables => 'cc' },
	{ output => 'environment', com_name => 'env' },
	    "The paleoenvironment of the collection site",
	{ output => 'tectonic_setting', com_name => 'tec' },
	    "The tectonic setting of the collection site",
	{ output => 'geology_comments', com_name => 'gcm' },
	    "General comments about the geology of the collection site");
    
    $ds->define_block('taxon_record' =>
      { output => 'taxon_name', com_name => 'tna' },
	  "The scientific name of the taxon",
      { output => 'taxon_rank', com_name => 'trn' },
	  "The taxonomic rank",
      { output => 'taxon_no', com_name => 'tid' },
	  "A unique identifier for the taxon.  These are currently positive integers,",
	  "but this could change and should B<not be relied on>.",
      { output => 'ident_name', com_name => 'ina', dedup => 'taxon_name' },
	  "The name under which the occurrence was actually identified",
      { output => 'ident_rank', com_name => 'irn', dedup => 'taxon_rank' },
	  "The taxonomic rank as actually identified",
      { output => 'ident_no', com_name => 'iid', dedup => 'taxon_no' },
	  "A unique identifier for the taxonomic name.");

    $ds->define_block( '1.1:colls:taxa' =>
      { output => 'taxa', com_name => 'tax', sub_record => 'taxon_record' },
	  "A list of records describing the taxa that have been identified",
	  "as appearing in the collection");
    
    $ds->define_block( '1.1:colls:rem' =>
      { set => 'collection_aka', join => '; ', if_format => 'txt,tsv,csv,xml' },
      { output => 'collection_aka', dwc_name => 'collectionRemarks', com_name => 'crm' },
	  "Any additional remarks that were entered about the collection");
    
    # Then define an output block for displaying stratigraphic results
    
    $ds->define_block('1.1:colls:strata' =>
	{ select => ['count(*) as n_colls', 'sum(n_occs) as n_occs'] },
	{ output => 'record_type', com_name => 'typ', value => 'stratum', com_value => 'str' },
	    "The type of this record: 'str' for a stratum",
	{ output => 'name', com_name => 'nam' },
	    "The name of the stratum",
	{ output => 'rank', com_name => 'rnk' },
	    "The rank of the stratum: formation, group or member",
	{ output => 'n_colls', com_name => 'nco', data_type => 'pos' },
	    "The number of fossil collections in the database that are associated with this stratum.",
	    "Note that if your search is limited to a particular geographic area, then",
	    "only collections within the selected area are counted.",
	{ output => 'n_occs', com_name => 'noc', data_type => 'pos' },
	    "The number of fossil occurrences in the database that are associated with this stratum.",
	    "The above note about geographic area selection also applies.");
    
    # And a block for basic geographic summary cluster info
    
    $ds->define_block( '1.1:colls:summary' =>
      { select => ['s.bin_id', 's.n_colls', 's.n_occs', 's.lat', 's.lng'] },
      { output => 'bin_id', com_name => 'oid' }, 
	  "A unique identifier for the cluster.  For now, these are positive",
	  "integers, but this might change and should B<not be relied on>.",
      { output => 'bin_id_1', com_name => 'lv1' }, 
	  "The identifier of the containing level-1 cluster, if any",
      { output => 'bin_id_2', com_name => 'lv2' }, 
	  "The identifier of the containing level-2 cluster, if any",
      { output => 'bin_id_3', com_name => 'lv3' },
	  "The identifier of the containing level-3 cluster, if any",
      # [Changed by Claude under the guidance of Michael McClennen: data1.1 rework. There
      # are now three cluster levels, so 'lv4' is always empty, and is not documented.]
      { output => 'bin_id_4', com_name => 'lv4' },
	  "The identifier of the containing level-4 cluster, if any", "!",
      { output => 'record_type', com_name => 'typ', value => 'clu' },
	  "The type of this object: 'clu' for a collection cluster",
      { output => 'n_colls', com_name => 'nco', data_type => 'pos' },
	  "The number of collections in this cluster",
      { output => 'n_occs', com_name => 'noc', data_type => 'pos' },
	  "The number of occurrences in this cluster",
      { output => 'lng', com_name => 'lng', data_type => 'dec' },
	  "The longitude of the centroid of this cluster",
      { output => 'lat', com_name => 'lat', data_type => 'dec' },
	  "The latitude of the centroid of this cluster");
    
    # Plus one for summary cluster extent
    
    $ds->define_block( '1.1:colls:ext' =>
      { select => ['s.lng_min', 'lng_max', 's.lat_min', 's.lat_max', 's.std_dev'] },
      { output => 'lng_min', com_name => 'lg1', data_type => 'dec' },
	  "The mimimum longitude for collections in this cluster",
      { output => 'lng_max', com_name => 'lg2', data_type => 'dec' },
	  "The maximum longitude for collections in this cluster",
      { output => 'lat_min', com_name => 'la1', data_type => 'dec' },
	  "The mimimum latitude for collections in this cluster",
      { output => 'lat_max', com_name => 'la2', data_type => 'dec' },
	  "The maximum latitude for collections in this cluster",
      { output => 'std_dev', com_name => 'std', data_type => 'dec' },
	  "The standard deviation of the coordinates in this cluster");
    
    # Finally, define rulesets to interpret the parmeters used with operations
    # defined by this class.
    
    $ds->define_set('1.1:colls:order' =>
	{ value => 'earlyage' },
	    "Results are ordered chronologically by early age bound, oldest to youngest unless you add C<.asc>",
	{ value => 'earlyage.asc', undocumented => 1 },
	{ value => 'earlyage.desc', undocumented => 1 },
	{ value => 'lateage' },
	    "Results are ordered chronologically by late age bound, oldest to youngest unless you add C<.asc>",
	{ value => 'lateage.asc', undocumented => 1 },
	{ value => 'lateage.desc', undocumented => 1 },
	{ value => 'agespread' },
	    "Results are ordered based on the difference between the early and late age bounds, starting",
	    "with occurrences with the largest spread (least precise temporal resolution) unless you add C<.asc>",
	{ value => 'agespread.asc', undocumented => 1 },
	{ value => 'agespread.desc', undocumented => 1 },
	{ value => 'formation' },
	    "Results are ordered by the stratigraphic formation in which they were found, sorted alphabetically.",
	{ value => 'formation.asc', undocumented => 1 },
	{ value => 'formation.desc', undocumented => 1 },
	{ value => 'stratgroup' },
	    "Results are ordered by the stratigraphic group in which they were found, sorted alphabetically.",
	{ value => 'stratgroup.asc', undocumented => 1 },
	{ value => 'stratgroup.desc', undocumented => 1 },
	{ value => 'member' },
	    "Results are ordered by the stratigraphic member in which they were found, sorted alphabetically.",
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
    
    $ds->define_set('1.1:colls:ident_select' =>
	{ value => 'latest' },
	    "Return the most recently published identification of each selected occurrence,",
	    "as long as it matches the other specified criteria.",
	{ value => 'orig' },
	    "Return the originally published identification of each selected occurence,",
	    "as long as it matches the other specified criteria.",
	{ value => 'all' },
	    "Return all matching identifications of each selected occurrence, each as a separate record");
    
    $ds->define_set('1.1:colls:pgmodel' =>
	{ value => 'scotese' },
	    "Use the paleogeographic model defined by L<C. R. Scotese|http://scotese.com/> (2002), which is the",
	    "one that this database has been using historically.",
	{ value => 'gplates' },
	    "Use the paleogeographic model defined by the GPlates software from the",
	    "L<EarthByte group|http://www.earthbyte.org/>.  By default, the coordinates",
	    "for each collection are calculated at the midpoint of its age range.",
	{ value => 'gp_early' },
	    "Use the GPlates model, calculating the rotations at the early end of each",
	    "collection's age range",
	{ value => 'gp_mid' },
	    "A synonym for the value C<gplates>.",
	{ value => 'gp_late' },
	    "Use the GPlates model, calculating the rotations at the late end of each",
	    "collection's age range");
    
    $ds->define_ruleset('1.1:main_selector' =>
	{ param => 'clust_id', valid => POS_VALUE, list => ',' },
	    "Return only records associated with the specified geographic clusters.",
	    "You may specify one or more cluster ids, separated by commas.",
	{ param => 'taxon_name', valid => \&PB1::TaxonData::validNameSpec },
	    "Return only records associated with the specified taxonomic name(s).  You may specify multiple names, separated by commas.",
	{ param => 'taxon_id', valid => POS_VALUE, list => ','},
	    "Return only records associated with the specified taxonomic name(s), specified by numeric identifier.",
	    "You may specify multiple identifiers, separated by commas.",
	# [Changed by Claude under the guidance of Michael McClennen: data1.1 rework. This
	# parameter was always ignored.]
	{ param => 'taxon_actual', valid => FLAG_VALUE },
	    "This parameter is no longer supported, and is ignored.",
	{ param => 'base_name', valid => \&PB1::TaxonData::validNameSpec, list => ',' },
	    "Return only records associated with the specified taxonomic name(s), I<including subtaxa>.",
	    "You may specify multiple names, separated by commas.",
	{ param => 'base_id', valid => POS_VALUE, list => ',' },
	    "Return only records associated with the specified taxonomic name(s), specified by numeric identifier, I<including subtaxa>.",
	    "You may specify multiple identifiers, separated by commas.",
	    "Note that you may specify at most one of 'taxon_name', 'taxon_id', 'base_name', 'base_id'.",
	{ at_most_one => ['taxon_name', 'taxon_id', 'base_name', 'base_id'] },
	{ param => 'exclude_id', valid => POS_VALUE, list => ','},
	    "Exclude any records whose associated taxonomic name is a child of the given name or names, specified by numeric identifier.",
	{ param => 'ident', valid => $ds->valid_set('1.1:colls:ident_select'), default => 'latest' },
	    "If more than one taxonomic identification is recorded for some or all of the selected occurrences,",
	    "this parameter specifies which are to be returned.  Values include:",
	    $ds->document_set('1.1:colls:ident_select'),
	{ param => 'lngmin', valid => DECI_VALUE },
	{ param => 'lngmax', valid => DECI_VALUE },
	    "Return only records whose present longitude falls within the given bounds.",
	    "If you specify one of these parameters then you must specify both.",
	    "If you provide bounds outside of the range -180\N{U+00B0} to 180\N{U+00B0}, they will be",
	    "wrapped into the proper range.  For example, if you specify C<lngmin=270 & lngmax=360>,",
	    "the query will be processed as if you had said C<lngmin=-90 & lngmax=0 >.  In this",
	    "case, all longitude values in the query result will be adjusted to fall within the actual",
	    "numeric range you specified.",
	{ param => 'latmin', valid => DECI_VALUE },
	    "Return only records whose present latitude is at least the given value.",
	{ param => 'latmax', valid => DECI_VALUE },
	    "Return only records whose present latitude is at most the given value.",
	{ together => ['lngmin', 'lngmax'],
	  error => "you must specify both of 'lngmin' and 'lngmax' if you specify either of them" },
	{ param => 'loc', valid => ANY_VALUE },		# This should be a geometry in WKT format
	    "Return only records whose present location (longitude and latitude) falls within",
	    "the specified shape, which must be given in L<WKT|https://en.wikipedia.org/wiki/Well-known_text> format",
	    "with the coordinates being longitude and latitude values.",
	{ param => 'plate', valid => POS_VALUE, list => "," },
	    "Return only records located on the specified geological plate(s), according",
	    "to the primary paleogeographic model specified by the parameter C<pgm>.  The value of",
	    "this parameter may be a comma-separated list of numeric plate identifiers.",
	{ optional => 'pgm', valid => $ds->valid_set('1.1:colls:pgmodel'), list => "," },
	    "Specify which paleogeographic model(s) to use when evaluating paleocoordinates.",
	    "You may specify one or more from the following list, separated by commas.",
	    "If you do not specify a value for this parameter, the default model is C<gplates>.",
	    $ds->document_set('1.1:colls:pgmodel'),
	{ param => 'country', valid => \&valid_country, list => ',', alias => 'cc', bad_value => '_' },
	    "Return only records whose geographic location falls within the specified country or countries.",
	    "The value of this parameter should be one or more",
	    "L<two-character country codes|http://en.wikipedia.org/wiki/ISO_3166-1_alpha-2> as a comma-separated list.",
	{ param => 'continent', valid => \&valid_continent, list => ',', bad_value => '_' },
	    "Return only records whose geographic location falls within the specified continent or continents.",
	    "The value of this parameter should be a comma-separated list of ",
	    "L<continent codes|op:config.txt?show=continents>.",
	{ param => 'formation', valid => ANY_VALUE, list => ',' },
	    "Return only records that fall within the named stratigraphic formation(s).  You may",
	    "specify more than one, separated by commas.",
	{ param => 'stratgroup', valid => ANY_VALUE, list => ',' },
	    "Return only records that fall within the named stratigraphic group(s).  You may",
	    "specify more than one, separated by commas.",
	{ param => 'member', valid => ANY_VALUE, list => ',' },
	    "Return only records that fall within the named stratigraphic member(s).  You may",
	    "specify more than one, separated by commas.",
	{ param => 'min_ma', valid => DECI_VALUE(0) },
	    "Return only records whose temporal locality is at least this old, specified in Ma.",
	{ param => 'max_ma', valid => DECI_VALUE(0) },
	    "Return only records whose temporal locality is at most this old, specified in Ma.",
	{ param => 'interval_id', valid => POS_VALUE },
	    "Return only records whose temporal locality falls within the given geologic time interval, specified by numeric identifier.",
	{ param => 'interval', valid => ANY_VALUE },
	    "Return only records whose temporal locality falls within the named geologic time interval.",
	{ at_most_one => ['interval_id', 'interval', 'min_ma'] },
	{ at_most_one => ['interval_id', 'interval', 'max_ma'] },
	{ optional => 'timerule', valid => ENUM_VALUE('contain','overlap','buffer') },
	    "Resolve temporal locality according to the specified rule:", "=over 4",
	    "=item contain", "Return only records whose temporal locality is strictly contained in the specified time range.",
	    "=item overlap", "Return only records whose temporal locality overlaps the specified time range by any amount, no matter how small.",
	    "=item buffer", "Return only records whose temporal locality overlaps the specified range and is contained",
	    "within the specified time range plus a buffer on either side.  If an interval from one of the timescales known to the database is",
	    "given, then the default buffer will be the intervals immediately preceding and following at the same level.",
	    "Otherwise, the buffer will default to 10 million years on either side.  This can be overridden using the parameters",
	    "C<earlybuffer> and C<latebuffer>.  This is the default value for this option.",
	{ optional => 'earlybuffer', valid => POS_VALUE },
	    "Override the default buffer period for the beginning of the time range when resolving temporal locality.",
	    "The value must be given in millions of years.  This option not relevant if C<timerule> is set to either C<contain> or C<overlap>.",
	{ optional => 'latebuffer', valid => POS_VALUE },
	    "Override the default buffer period for the end of the time range when resolving temporal locality.",
	    "The value must be given in millions of years.  This option not relevant if C<timerule> is set to either C<contain> or C<overlap>.");
    
    $ds->define_ruleset('1.1:colls:specifier' =>
	{ param => 'id', valid => POS_VALUE, alias => 'coll_id' },
	    "The identifier of the collection you wish to retrieve (REQUIRED)");
    
    $ds->define_ruleset('1.1:colls:selector' =>
	{ param => 'id', valid => INT_VALUE, list => ',', alias => 'coll_id' },
	    "A comma-separated list of collection identifiers.");
    
    $ds->define_ruleset('1.1:colls:display' =>
	"You can use the following parameter to request additional information about each",
	"retrieved collection:",
	{ optional => 'show', list => q{,},
	  valid => $ds->valid_set('1.1:colls:basic_map') },
	    "Selects additional information to be returned",
	    "along with the basic record for each collection.  Its value should be",
	    "one or more of the following, separated by commas:",
	    $ds->document_set('1.1:colls:basic_map'),
	{ optional => 'order', valid => $ds->valid_set('1.1:colls:order'), split => ',' },
	    "Specifies the order in which the results are returned.  You can specify multiple values",
	    "separated by commas, and each value may be appended with C<.asc> or C<.desc>.  Accepted values are:",
	    $ds->document_set('1.1:colls:order'),
	    "If no order is specified, results are sorted by collection identifier.",
	{ ignore => 'level' });
    
    $ds->define_ruleset('1.1:colls:single' => 
	"The following required parameter selects a record to retrieve:",
    	{ require => '1.1:colls:specifier', 
	  error => "you must specify a collection identifier, either in the URL or with the 'id' parameter" },
    	{ allow => '1.1:colls:display' },
    	{ allow => '1.1:special_params' },
        "^You can also use any of the L<special parameters|node:special> with this request");

    $ds->define_ruleset('1.1:colls:list' => 
	"You can use the following parameter if you wish to retrieve information about",
	"a known list of collections, or to filter a known list against other criteria such as location or time.",
	"Only the records which match the other parameters that you specify will be returned.",
    	{ allow => '1.1:colls:selector' },
        ">>The following parameters can be used to query for collections by a variety of criteria.",
	"Except as noted below, you may use these in any combination.",
	"These parameters can all be used to select either occurrences, collections, or associated references.",
   	{ allow => '1.1:main_selector' },
	{ allow => '1.1:common:select_crmod' },
	{ allow => '1.1:common:select_ent' },
	{ require_any => ['1.1:colls:selector', '1.1:main_selector',
			  '1.1:common:select_crmod', '1.1:common:select_ent'] },
	">>You can also specify any of the following parameters:",
    	{ allow => '1.1:colls:display' },
    	{ allow => '1.1:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request");
    
    $ds->define_ruleset('1.1:colls:refs' =>
	"You can use the following parameters if you wish to retrieve the references associated",
	"with a known list of collections, or to filter a known list against",
	"other criteria such as location or time.",
	"Only the records which match the other parameters that you specify will be returned.",
	{ allow => '1.1:colls:selector' },
        ">>The following parameters can be used to retrieve the references associated with occurrences",
	"selected by a variety of criteria.  Except as noted below, you may use these in any combination.",
	"These parameters can all be used to select either occurrences, collections, or associated references.",
	{ allow => '1.1:main_selector' },
	{ allow => '1.1:common:select_crmod' },
	{ allow => '1.1:common:select_ent' },
	{ require_any => ['1.1:colls:selector', '1.1:main_selector',
			  '1.1:common:select_crmod', '1.1:common:select_ent'] },
	">>You can also specify any of the following parameters:",
	{ allow => '1.1:refs:filter' },
	{ allow => '1.1:refs:display' },
	{ allow => '1.1:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request.");
    
    $ds->define_ruleset('1.1:toprank_selector' =>
	{ param => 'show', valid => ENUM_VALUE('formation', 'ref', 'author'), list => ',' });
    
    $ds->define_ruleset('1.1:colls:toprank' => 
    	{ require => '1.1:main_selector' },
    	{ require => '1.1:toprank_selector' },
    	{ allow => '1.1:special_params' });
    
    $ds->define_ruleset('1.1:strata:selector' =>
	{ param => 'name', valid => ANY_VALUE },
	    "A full or partial name.  You can use % and _ as wildcards, but the query",
	    "will be very slow if you put a wildcard at the beginning",
	{ optional => 'rank', valid => ENUM_VALUE('formation','group','member') },
	    "Return only strata of the specified rank: formation, group or member",
	{ param => 'lngmin', valid => DECI_VALUE },
	{ param => 'lngmax', valid => DECI_VALUE },
	{ param => 'latmin', valid => DECI_VALUE },
	{ param => 'latmax', valid => DECI_VALUE },
	    "Return only strata associated with some occurrence whose geographic location falls within the given bounding box.",
	    "The longitude boundaries will be normalized to fall between -180 and 180, and will generate",
	    "two adjacent bounding boxes if the range crosses the antimeridian.",
	    "Note that if you specify C<lngmin> then you must also specify C<lngmax>.",
	{ together => ['lngmin', 'lngmax'],
	  error => "you must specify both of 'lngmin' and 'lngmax' if you specify either of them" },
	{ param => 'loc', valid => ANY_VALUE },		# This should be a geometry in WKT format
	    "Return only strata associated with some occurrence whose geographic location falls",
	    "within the specified geometry, specified in WKT format.");
    
    $ds->define_ruleset('1.1:strata:list' =>
	{ require => '1.1:strata:selector' },
	{ allow => '1.1:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request.");
    
    $ds->define_ruleset('1.1:strata:auto' =>
	{ require => '1.1:strata:selector' },
	{ allow => '1.1:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request.");
    
    $ds->define_ruleset('1.1:summary_display' =>
	"You can use the following parameter to request additional information about each",
	"retrieved cluster:",
	{ param => 'show', list => q{,},
	  valid => $ds->valid_set('1.1:colls:summary_map') },
	    "This parameter is used to select additional information to be returned",
	    "along with the basic record for each cluster.  Its value should be",
	    "one or more of the following, separated by commas:",
	    $ds->document_set('1.1:colls:summary_map'),);
    
    $ds->define_ruleset('1.1:colls:summary' => 
	"The following required parameter selects from one of the available clustering levels:",
	{ param => 'level', valid => POS_VALUE, default => 1 },
	    "Return records from the specified cluster level.  You can find out which",
	    "levels are available by means of the L<config|node:config> URL path.",
	">>You can use the following parameters to query for summary clusters by",
	"a variety of criteria.  Except as noted below, you may use these in any combination.",
    	{ allow => '1.1:main_selector' },
	">>You can use the following parameter if you wish to retrieve information about",
	"the summary clusters which contain a specified collection or collections.",
	"Only the records which match the other parameters that you specify will be returned.",
    	{ allow => '1.1:colls:selector' },
	{ allow => '1.1:common:select_crmod' },
	{ allow => '1.1:common:select_ent' },
    	{ allow => '1.1:summary_display' },
    	{ allow => '1.1:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request");
    
}


# fixTimeOutput ( record )
# 
# Adjust the time output by truncating unneeded digits.

sub fixTimeOutput {
    
    my ($self, $record) = @_;
    
    $record->{early_age} =~ s/\.?0+$// if defined $record->{early_age};
    $record->{late_age} =~ s/\.?0+$// if defined $record->{late_age};
}


# list_colls_v12 ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Answer
# colls/list by running the data1.2 operation colls/list, then converting each record
# into the one the data1.1 output blocks expect.

sub list_colls_v12 {
    
    my ($request) = @_;
    
    my %params = ( extids => 'no', show => $request->v12_colls_show );
    
    v12_main_selection($request, \%params, 'colls', { id => 'coll_id' });
    
    # Translate the order. Data1.1 sorts by collection number if none is given. Data1.2
    # has no order by plate.
    
    my %ORDER_MAP = ( earlyage => 'max_ma', lateage => 'min_ma', agespan => 'agespread',
		      geogroup => 'stratgroup' );
    my @order;
    
    foreach my $term ( $request->clean_param_list('order') )
    {
	my ($name, $dir) = $term =~ /^(\w+)(.*)/;
	
	if ( $name eq 'plate' )
	{
	    $request->add_warning("The order 'plate' is not supported, and was ignored");
	    next;
	}
	
	push @order, ($ORDER_MAP{$name} || $name) . $dir;
    }
    
    $params{order} = @order ? join(',', @order) : 'id';
    
    PB1::Translate::v12_special_params($request, \%params);
    
    my $r2 = PB1::Translate::v12_list_execute($request, 'colls/list.json', \%params) or return;
    
    PB1::Translate::v12_take_result($request, $r2, sub {
	my ($request, $record) = @_;
	v12_collection_record($record);
    });
    
    return 1;
}


# get_colls_v12 ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Answer
# colls/single by running the data1.2 operation colls/single. An identifier that is
# not found gives an empty result, as in data1.1.

sub get_colls_v12 {
    
    my ($request) = @_;
    
    my %params = ( extids => 'no', show => $request->v12_colls_show,
		   coll_id => $request->clean_param('id') );
    
    my $r2 = PB1::Translate::v12_list_execute($request, 'colls/single.json', \%params) or return;
    
    $request->{main_record} = v12_collection_record($r2->{main_record}) if $r2->{main_record};
    
    return 1;
}


# refs_colls_v12 ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Answer
# colls/refs by running the data1.2 operation colls/refs. Data1.1 returned all of the
# references of the selected collections, primary and secondary, and always gave the
# comments in RIS.

sub refs_colls_v12 {
    
    my ($request) = @_;
    
    my %params = ( extids => 'no', ref_type => 'all' );
    
    v12_main_selection($request, \%params, 'colls', { id => 'coll_id' });
    
    PB1::Translate::v12_refs_params($request, \%params);
    PB1::Translate::v12_special_params($request, \%params);
    
    my $r2 = PB1::Translate::v12_list_execute($request, 'colls/refs.json', \%params) or return;
    
    PB1::Translate::v12_take_refs($request, $r2, 'keep comments');
    
    return 1;
}


# summary_colls_v12 ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Answer
# colls/summary by running the data1.2 operation colls/summary, which gives the same
# clusters. Data1.2 gives the cluster levels only with 'show=bin'.

sub summary_colls_v12 {
    
    my ($request) = @_;
    
    my %SHOW_MAP = ( ext => 'ext', time => 'time' );
    
    my @show = ('bin', grep { $_ } map { $SHOW_MAP{$_} } $request->clean_param_list('show'));
    
    my %params = ( extids => 'no', show => join(',', @show),
		   level => $request->clean_param('level') );
    
    v12_main_selection($request, \%params, 'colls', { id => 'coll_id' });
    
    PB1::Translate::v12_special_params($request, \%params);
    
    my $r2 = PB1::Translate::v12_list_execute($request, 'colls/summary.json', \%params) or return;
    
    PB1::Translate::v12_take_result($request, $r2, sub { });
    
    return 1;
}


# strata_v12 ( arg )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Answer
# strata/list and strata/auto (with $arg 'auto'). Data1.1 gave one record for each
# group, formation and member name of the selected collections, with the number of
# collections and occurrences, filtered by name (matched as with SQL LIKE, as a prefix
# for strata/auto) and rank, and sorted by name. Data1.2 strata/list gives a record for
# each combination of formation, member and country, so its records are grouped here.
# The counts add up to those of data1.1.

sub strata_v12 {
    
    my ($request, $arg) = @_;
    
    my $name = $request->clean_param('name');
    my $rank = $request->clean_param('rank');
    
    $name .= '%' if defined $name && $name ne '' && defined $arg && $arg eq 'auto';
    
    my %params = ( extids => 'no', limit => 'all' );
    
    $params{name} = $name if defined $name && $name ne '';
    
    foreach my $p ( qw(lngmin lngmax latmin latmax loc) )
    {
	my $v = $request->clean_param($p);
	$params{$p} = $v if defined $v && $v ne '';
    }
    
    $params{all_records} = 1 unless grep { defined $params{$_} } qw(name lngmin latmin loc);
    
    my $r2 = PB1::Translate::v12_list_execute($request, 'strata/list.json', \%params) or return;
    
    my @rows = @{$r2->{main_result} || []};
    
    if ( my $sth = $r2->{main_sth} )
    {
	while ( my $r = $sth->fetchrow_hashref )
	{
	    push @rows, $r;
	}
    }
    
    # Group the rows by rank and name. As in the data1.1 SQL, names that differ only in
    # case are the same stratum. Its name is the spelling used by the most collections
    # (the data1.1 SQL took whichever it found first).
    
    my (%strata, %spelling);
    
    foreach my $r ( @rows )
    {
	foreach my $s ( [ 'group', $r->{grp} ], [ 'formation', $r->{formation} ],
			[ 'member', $r->{member} ] )
	{
	    my ($srank, $sname) = @$s;
	    next unless defined $sname && $sname ne '';
	    
	    my $key = "$srank\t" . lc $sname;
	    
	    my $stratum = $strata{$key} ||= { record_type => 'stratum', rank => $srank,
					      n_colls => 0, n_occs => 0 };
	    
	    $stratum->{n_colls} += $r->{n_colls} || 0;
	    $stratum->{n_occs} += $r->{n_occs} || 0;
	    $spelling{$key}{$sname} += $r->{n_colls} || 0;
	}
    }
    
    foreach my $key ( keys %strata )
    {
	my $s = $spelling{$key};
	($strata{$key}{name}) = sort { $s->{$b} <=> $s->{$a} || $a cmp $b } keys %$s;
    }
    
    # Filter them by name and rank, as data1.1 did, and sort them by name. SQL LIKE is
    # case-insensitive, and its wildcards are % and _.
    
    my $pattern;
    
    if ( defined $name && $name ne '' )
    {
	my $re = join('', map { $_ eq '%' ? '.*' : $_ eq '_' ? '.' : quotemeta($_) }
		      split /([%_])/, $name);
	$pattern = qr{^$re$}i;
    }
    
    my @result = sort { lc $a->{name} cmp lc $b->{name} || $a->{rank} cmp $b->{rank} }
	grep { (! $pattern || $_->{name} =~ $pattern) && (! $rank || $_->{rank} eq $rank) }
	    values %strata;
    
    $request->{main_result} = \@result;
    
    return 1;
}


# v12_colls_show ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Translate
# the 'show' values of a colls/list or colls/single request into data1.2 ones. The
# block 'secref' is always included, because the data1.1 field 'reference_no' lists the
# secondary references too, and so is 'loc', which selects the fields from which the
# data1.1 basic block builds the code 'llp'.

sub v12_colls_show {
    
    my ($request) = @_;
    
    my %SHOW_MAP = ( bin => 'bin', attr => 'refattr', ref => 'ref', loc => 'loc',
		     paleoloc => 'paleoloc', prot => 'prot', time => 'time', strat => 'strat',
		     stratext => 'stratext', lith => 'lith', lithext => 'lithext', geo => 'geo',
		     ent => 'ent', entname => 'entname', crmod => 'crmod' );
    
    my @show = ('secref', 'loc');
    
    foreach my $v ( $request->clean_param_list('show') )
    {
	push @show, $SHOW_MAP{$v} if $SHOW_MAP{$v};
    }
    
    return join(',', @show);
}


# v12_collection_record ( record )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Convert a
# raw collection record from data1.2 into the one the data1.1 output blocks expect. Most
# fields already have the data1.1 names; data1.2 calls the collection subset
# 'container_no'. The data1.1 basic block builds the code 'llp' from 'llb' and 'llp',
# and the list of references from 'reference_nos'. The block 'attr' builds the
# attribution from the fields 'a_*'.

sub v12_collection_record {
    
    my ($r) = @_;
    
    $r->{llb} = $r->{latlng_basis};
    $r->{llp} = $r->{latlng_precision};
    $r->{collection_subset} = $r->{container_no};
    $r->{r_editors} //= $r->{r_editor};
    
    if ( defined $r->{r_al1} )
    {
	$r->{"a_$_"} = $r->{"r_$_"} foreach qw(ai1 al1 ai2 al2 oa pubyr);
    }
    
    return $r;
}


# v12_main_selection ( request, params, prefix, id_map )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Add to the
# hash $params the data1.2 counterparts of the data1.1 parameters that select
# collections and occurrences (1.1:main_selector). The dates and people select records
# of the kind given by $prefix ('occs' or 'colls'). The hash $id_map gives the data1.2
# names of the identifier parameters of the operation. The parameter 'taxon_actual'
# made no difference in data1.1, so it is ignored. The default time rule in data1.1 is
# 'buffer', with bounds that data1.1 took from a table (see v12_interval_buffers).

sub v12_main_selection {
    
    my ($request, $params, $prefix, $id_map) = @_;
    
    my $valid = $request->{valid};
    
    my %PARAM_MAP = ( %$id_map, clust_id => 'clust_id',
		      taxon_name => 'taxon_name', taxon_id => 'taxon_id',
		      base_name => 'base_name', base_id => 'base_id', exclude_id => 'exclude_id',
		      ident => 'idtype', lngmin => 'lngmin', lngmax => 'lngmax',
		      latmin => 'latmin', latmax => 'latmax', loc => 'loc', plate => 'plate',
		      pgm => 'pgm', country => 'cc', continent => 'continent',
		      formation => 'formation', stratgroup => 'stratgroup', member => 'member',
		      min_ma => 'min_ma', max_ma => 'max_ma', interval_id => 'interval_id',
		      interval => 'interval', timerule => 'timerule', earlybuffer => 'timebuffer',
		      latebuffer => 'latebuffer' );
    
    foreach my $p ( qw(created_before created_after modified_before modified_after
		       authorized_by entered_by modified_by touched_by) )
    {
	$PARAM_MAP{$p} = "${prefix}_$p";
    }
    
    foreach my $p ( keys %PARAM_MAP )
    {
	my $v = $valid->value($p);
	next unless defined $v && $v ne '';
	$v = join(',', @$v) if ref $v eq 'ARRAY';
	
	# The data1.1 validation quotes dates for SQL, as in "'2015-01-01 00:00:00'".
	
	$v =~ s/^'(.*)'$/$1/ if $p =~ /^(created|modified)_(before|after)$/;
	
	$params->{$PARAM_MAP{$p}} = $v;
    }
    
    $params->{timerule} ||= 'buffer';
    
    v12_interval_buffers($request, $params);
}


# v12_interval_buffers ( request, params )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] With the time
# rule 'buffer' (the data1.1 default) and an interval, data1.1 took the bounds of the
# buffer from the interval buffer table. Data1.2 computes them from 'timebuffer' and
# 'latebuffer', so these are set in the hash $params to give the same bounds, unless the
# request specified them itself. Data1.2 replaces a late buffer of zero with the early
# buffer, so a negligible one is given instead.

sub v12_interval_buffers {
    
    my ($request, $params) = @_;
    
    my $time_rule = $request->clean_param('timerule') || 'buffer';
    my $interval_no = $request->clean_param('interval_id');
    my $interval_name = $request->clean_param('interval');
    
    return unless $time_rule eq 'buffer' && ($interval_no || $interval_name);
    
    my $dbh = $request->get_connection;
    my ($early_age, $late_age, $early_bound, $late_bound);
    
    if ( $interval_no )
    {
	my $quoted = $dbh->quote($interval_no);
	
	($early_age, $late_age, $early_bound, $late_bound) = $dbh->selectrow_array("
		SELECT early_age, late_age, early_bound, late_bound
		FROM $INTERVAL_DATA as i LEFT JOIN $SCALE_MAP as sm using (interval_no)
			LEFT JOIN $INTERVAL_BUFFER using (interval_no)
		WHERE interval_no = $quoted ORDER BY sm.scale_no LIMIT 1");
    }
    
    else
    {
	my $quoted = $dbh->quote($interval_name);
	
	($early_age, $late_age, $early_bound, $late_bound) = $dbh->selectrow_array("
		SELECT early_age, late_age, early_bound, late_bound
		FROM $INTERVAL_DATA as i LEFT JOIN $SCALE_MAP as sm using (interval_no)
			LEFT JOIN $INTERVAL_BUFFER using (interval_no)
		WHERE interval_name like $quoted ORDER BY sm.scale_no LIMIT 1");
    }
    
    # If the interval is not found, leave it to data1.2 to report.
    
    return unless defined $early_age;
    
    $early_bound //= $early_age + ( $early_age > 65 ? 12 : 5 );
    $late_bound //= $late_age - ( $late_age > 65 ? 12 : 5 );
    $late_bound = 0 if $late_bound < 0;
    
    unless ( $request->clean_param('earlybuffer') )
    {
	$params->{timebuffer} = $early_bound - $early_age;
    }
    
    unless ( $request->clean_param('latebuffer') )
    {
	my $late_buffer = $late_age - $late_bound;
	$params->{latebuffer} = $late_buffer > 0 ? $late_buffer : '0.000001';
    }
}


# set_collection_refs ( record )
# 
# Set the reference_no field based on reference_no and reference_nos.  The
# latter holds all of the reference numbers as a comma-separated list, the
# former holds the primary reference number which should always be reported
# first.  The result must be a listref, even if there is only one reference
# number reported.

sub set_collection_refs {
    
    my ($self, $record) = @_;
    
    my @refs; @refs = split qr{,}, $record->{reference_nos} if $record->{reference_nos};
    
    foreach my $i (0..$#refs)
    {
	if ( $refs[$i] == $record->{reference_no} )
	{
	    splice(@refs, $i, 1);
	    unshift @refs, $record->{reference_no};
	}
    }
    
    return \@refs;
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

    my ($self, $record) = @_;
    
    return $BASIS_CODE{$record->{llb}||''} . $PREC_CODE{$record->{llp}||''};
}


# valid_country ( )
# 
# Validate values for the 'country' parameter.

my $country_error = "bad value {value} for {param}: must be a country code from ISO-3166-1 alpha-2";

sub valid_country {
    
    my ($value, $context) = @_;
    
    # Start with a simple syntactic check.
    
    return { error => $country_error }
	unless $value =~ /^[a-zA-Z]{2}$/;
    
    # Then check it against the database.
    
    my $valid = exists $COUNTRY_NAME{uc $value};
    
    return $valid ? { value => uc $value }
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


# prune_field_list ( )
# 
# This routine is called as a hook after the request is configured.  It
# deletes any unnecessary fields from the field list, so they will not show up
# in fixed-format output.

sub prune_field_list {
    
    my ($self) = @_;
    
    my $field_list = $self->output_field_list;
    
    # If the '1.1:colls:paleoloc' block is selected, then trim any unused
    # fields.
    
    if ( $self->block_selected('1.1:colls:paleoloc') )
    {
	my (@pgmodels) = $self->clean_param_list('pgm');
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


1;
