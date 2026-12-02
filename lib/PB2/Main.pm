# 
# Paleobiology Data Service version 1.2
# 
# This file defines version 1.2 of the Paleobiology Data Service.
# 
# Author: Michael McClennen <mmcclenn@geology.wisc.edu>

use strict;
use feature 'unicode_strings';

package PBData;

use PB2::CommonData;
use PB2::ConfigData;
use PB2::IntervalData;
# [Removed by Claude under the guidance of Michael McClennen: 'use PB2::TimescaleData'. That
# module was deleted; no route used it, and the timescale routes use PB2::IntervalData.]
use PB2::TaxonData;
# [Removed by Claude under the guidance of Michael McClennen: 'use PB2::PlaceData'. That
# module was obsolete and has been deleted; no route used it.]
use PB2::CollectionData;
use PB2::OccurrenceData;
use PB2::SpecimenData;
use PB2::DiversityData;
use PB2::ReferenceData;
use PB2::PersonData;
use PB2::PublicationData;
use PB2::ArchiveData;
use PB2::CombinedData;
use PB2::ResourceData;
use PB2::Statistics;
use PB2::Authentication;
use PB2::MainEntry;

our ($DROP_TABLE);

{
    # We start by defining a data service instance for version 1.2. We provide the ability to
    # override the path prefix and version string using the configuration file, so that test
    # versions can be run separately from the main version.
    
    my $path_prefix = Dancer::config->{override_prefix} || 'data1.2/';
    my $version_string = Dancer::config->{override_version} || 'v2';
    
    # Now define the data service instance.
    
    our ($ds2) = Web::DataService->new(
	{ name => '1.2',
	  title => 'PBDB Data Service',
	  path_prefix => $path_prefix,
	  version => $version_string,
	  features => 'standard',
	  special_params => 'standard,count=rowcount',
	  ruleset_prefix => '1.2:',
	  doc_template_dir => 'doc/1.2',
	  doc_compile_dir => 'doc/ttc-1.2' });
    
    
    # We then define the vocabularies that will be used to label the data
    # fields returned by this service.
    
    $ds2->define_vocab(
        { name => 'null', disabled => 1 },	 
	{ name => 'pbdb', title => 'PaleobioDB field names',
	  use_field_names => 1 },
	    "The PBDB vocabulary is derived from the underlying field names and values in the database,",
	    "augmented by a few new fields. For the most part any response that uses this vocabulary",
	    "will be directly comparable to downloads from the PBDB Classic interface.",
	    "This vocabulary is the default for L<text format|node:formats/text> responses.",
	{ name => 'com', title => 'Compact field names' },
	    "The Compact vocabulary is a set of 3-character field names designed to minimize",
	    "the size of the response message.  This is the default for L<JSON format|node:formats/json>",
	    "responses. Some of the field values are similarly abbreviated, while others are conveyed",
	    "in their entirety. For details, see the documentation for the individual response fields.",
	{ name => 'bibjson', title => 'BibJSON field names' },
	    "The BibJSON vocabulary uses the field names and value formats defined for ",
	    "L<BibTeX|https://en.wikipedia.org/wiki/BibTeX#Bibliographic_information_file>, ",
	    "which is the vocabulary used for BibJSON.",
	{ name => 'dwc', title => 'Darwin Core', disabled => 1 },
	    "The Darwin Core vocabulary follows the L<Darwin Core standard|https://github.com/tdwg/dwc>",
	    "set by the L<TDWG|https://www.tdwg.org/>.  This includes both the field names and field",
	    "values. Because the Darwin Core standard is XML-based, it is very strict.  Many",
	    "but not all of the fields can be expressed in this vocabulary; those that",
	    "cannot are unavoidably left out of the response.");
    
    
    # Then the formats in which data can be returned.
    
    $ds2->define_format(
	{ name => 'json', content_type => 'application/json',
	  doc_node => 'formats/json', title => 'JSON',
	  default_vocab => 'com' },
	    "The JSON format is intended primarily to support client applications,",
	    "including the PBDB Navigator.  Response fields are named using compact",
	    "3-character field names.",
	{ name => 'xml', disabled => 1, content_type => 'text/xml', title => 'XML',
	  doc_node => 'formats/xml', disposition => 'attachment',
	  default_vocab => 'dwc' },
	    "The XML format is intended primarily to support data interchange with",
	    "other databases, using the Darwin Core element set.",
	{ name => 'txt', content_type => 'text/plain',
	  doc_node => 'formats/text', title => 'Comma-separated text',
	  default_vocab => 'pbdb' },
	    "The text formats (txt, tsv, csv) are intended primarily for researchers",
	    "downloading data from the database.  These downloads can easily be",
	    "loaded into spreadsheets or other analysis tools.  The field names are",
	    "taken from the PBDB Classic interface, for compatibility with existing",
	    "tools and analytical procedures.",
	{ name => 'csv', content_type => 'text/csv',
	  disposition => 'attachment',
	  doc_node => 'formats/text', title => 'Comma-separated text',
	  default_vocab => 'pbdb' },
	    "The text formats (txt, tsv, csv) are intended primarily for researchers",
	    "downloading data from the database.  These downloads can easily be",
	    "loaded into spreadsheets or other analysis tools.  The field names are",
	    "taken from the PBDB Classic interface, for compatibility with existing",
	    "tools and analytical procedures.",
	{ name => 'tsv', content_type => 'text/tab-separated-values', 
	  disposition => 'attachment',
	  doc_node => 'formats/text', title => 'Tab-separated text',
	  default_vocab => 'pbdb' },
	    "The text formats (txt, tsv, csv) are intended primarily for researchers",
	    "downloading data from the database.  These downloads can easily be",
	    "loaded into spreadsheets or other analysis tools.  The field names are",
	    "taken from the PBDB Classic interface, for compatibility with existing",
	    "tools and analytical procedures.",
	{ name => 'html', content_type => 'text/html', doc_node => 'formats/html', 
	  module => '', title => 'HTML' },
	    "The HTML format is used for active pages such as API sandboxes.",
	{ name => 'larkin', content_type => 'application/json',
	  doc_node => 'formats/larkin', title => 'Larkin', default_vocab => '',
	  module => 'Larkin' },
	    "This format is used for operations that replace the old Larkin data service,",
	    "written in Javascript,",
	    "that was used to provide data to the frontend website. This format is",
	    "designed to produce the same output as the old data service.",
	{ name => 'ris', content_type => 'application/x-research-info-systems',
	  doc_node => 'formats/ris', title => 'RIS', disposition => 'attachment',
	  encode_as_text => 1, default_vocab => '', module => 'RISFormat'},
	    "The L<RIS format|http://en.wikipedia.org/wiki/RIS_(file_format)> is a",
	    "common format for bibliographic references.",
	{ name => 'png', content_type => 'image/png', module => '',
	  default_vocab => '', doc_node => 'formats/png', title => 'PNG' },
	    "The PNG suffix is used with a few URL paths to fetch images stored",
	    "in the database.");
    
    
    # Then define the URL paths that this subservice will accept.  We start with
    # the root of the hierarchy, which sets defaults for all the rest of the nodes.
    
    $ds2->define_node({ path => '/', 
			public_access => 1,
			doc_default_op_template => 'operation.tt',
			allow_format => 'json,csv,tsv,txt',
			allow_vocab => 'pbdb,com',
			default_save_filename => 'pbdb_data',
			stream_threshold => (1024 * 1024),
			doc_max_age => 86400,
			get_connection_hook => \&do_rollback,
			before_operation_hook => \&PB2::ArchiveEntry::check_archive,
			after_operation_hook => \&finish_request,
			title => 'Documentation' });
    
    # Make sure that we do a rollback before every operation, just in case the
    # previous operation executed by this process left an unclosed transaction.
    
    sub do_rollback {

	my ($request, $dbh) = @_;
	$dbh->do("ROLLBACK") if $dbh;
    }
    
    # If a temporary table has been created during the operation, drop it now to
    # immediately free up the memory.

    sub finish_request {
	
	my ($request) = @_;
	
	if ( $DROP_TABLE )
	{
	    $request->debug_line("DROP TABLE IF EXISTS $DROP_TABLE") if $request->debug;
	    my $dbh = $request->get_connection();
	    $dbh->do("DROP TABLE IF EXISTS $DROP_TABLE");
	    $DROP_TABLE = undef;
	}
    }
    
    # If a default_limit value was defined in the configuration file, get that
    # now so that we can use it to derive limits for certain nodes.
    
    my $base_limit = $ds2->node_attr('/', 'default_limit');
    my $taxa_limit = $base_limit ? $base_limit * 5 : undef;
    $taxa_limit = 20000 if defined $taxa_limit && $taxa_limit < 20000;
    my $ref_limit = $base_limit ? $base_limit * 5 : undef;
    $ref_limit = 10000 if defined $ref_limit && $ref_limit < 10000;
    
    # Configuration. This path is used by clients who need to configure themselves
    # based on parameters supplied by the data service.
    
    $ds2->define_node({ path => 'config',
			place => 10,
			title => 'Client Configuration',
			usage => [ "config.json?show=all",
				   "config.txt?show=clusters" ],
			max_age => 86400,
			role => 'PB2::ConfigData',
			method => 'get',
			optional_output => '1.2:config:get_map' },
	"The B<C<config>> operation provides information about the structure,",
	"encoding and organization",
	"of the information in the database. It is designed to enable the easy",
	"configuration of client applications.");
    
    # Combined data.
    
    $ds2->define_node({ path => 'combined',
			place => 11,
			title => 'Combined Data',
			role => 'PB2::CombinedData' },
	"The operations in this category provide access to multiple types of data records,",
	"including auto-completion for client applications.");
    
    $ds2->define_node({ path => 'combined/auto',
			place => 1,
			title => 'General auto-completion',
			max_age => 3600,
			method => 'auto_complete',
			output => '1.2:combined:auto',
			optional_output => '1.2:combined:auto_optional'},
	"The B<C<combined/auto>> operation returns a list of names matching any string of",
	"characters. This operation is intended",
	"to be used for auto-completion in client applications. The desired record types",
	"can be specified using the B<C<type>> parameter, and the number of records to be returned",
	"using B<C<limit>>.");
    
    $ds2->define_node({ path => 'combined/associated',
			place => 1,
			title => 'List various types of records associated with bibliographic references',
			method => 'list_associated',
			output => '1.2:combined:associated',
			optional_output => '1.2:combined:associated_optional'},
	"The B<C<combined/associated>> operation returns a list of records of the specified",
	"types that are associated with the",
	"specified bibliographic reference(s). The desired record types can be specified",
	"using the B<C<type>> parameter.");

    $ds2->define_node({ path => 'combined/uploads',
			place => 1,
			title => 'List uploads to this database',
			method => 'list_uploads',
			output => '1.2:combined:uploads' },
	"The B<C<combined/uploads>> operation returns a list of data uploads that have been",
	"made to this database. It can also be used to check that a prospective upload name",
	"is available for use.");
    
    # Occurrences.  These paths are used to fetch information about fossil
    # occurrences known to the database.
    
    $ds2->define_node({ path => 'occs',
			place => 1,
			title => 'Fossil Occurrences',
			role => 'PB2::OccurrenceData',
			allow_format => '+xml' },
	"A fossil occurence represents the occurrence of a particular organism at a particular",
	"location in time and space. Each occurrence is a member of a single fossil collection,",
	"and has a taxonomic identification which may be more or less specific.  The fossil occurrence",
	"records are the core data concept around which this database is built.");
    
    $ds2->define_node({ path => 'occs/single',
			place => 1,
			usage => [ "/occs/single.json?id=1001&show=loc", 
				   "/occs/single.txt?id=1001&show=loc,crmod" ],
			method => 'get_occ',
			before_operation_hook => 'prune_field_list',
			output => '1.2:occs:basic',
			optional_output => '1.2:occs:basic_map',
			title => 'Single fossil occurrence'},
	"The operation B<C<occs/single>> returns information about a single occurrence,",
	"selected by its identifier.",
	"Depending upon which output blocks you select, the response will contain some",
	"fields describing the occurrence and some describing the collection to which it belongs.");
    
    $ds2->define_node({ path => 'occs/list',
			place => 2,
			usage => [ "/occs/list.txt?base_name=Cetacea&interval=Miocene&show=loc,class",
				   "/occs/list.json?base_name=Cetacea&interval=Miocene&show=loc,class" ],
			method => 'list_occs',
			before_operation_hook => 'prune_field_list',
			output => '1.2:occs:basic',
			optional_output => '1.2:occs:basic_map',
			title => 'List of fossil occurrences' },
	"The operation B<C<occs/list>> returns information about one or more occurrences,",
	"selected according to the parameters you provide.",
	"You can select occurrences by taxonomy, geography, age, environment, and many",
	"other criteria. If you select the C<csv> or C<tsv> output format, the output you get",
	"will be very similar to the Classic occurrence download.");
    
    $ds2->define_node({ path => 'occs/geosum',
			place => 2,
			usage => [ "occs/geosum.json?base_name=cetacea&level=2",
				   "config.json?show=clusters" ],
			max_age => 86400,
			role => 'PB2::CollectionData',
			method => 'summary',
			output => '1.2:colls:summary',
			optional_output => '1.2:colls:summary_map',
			title => 'Geographic summary of fossil occurrences' },
	"The operation B<C<occs/geosum>> summarizes the selected set of occurrences",
	"by mapping them into geographic clusters. Its purpose is to provide for the",
	"generation of maps displaying the geographic distribution of",
	"Fossil Occurrences.  You can specify any of the parameters that are available for the",
	"L<occs/list|node:occs/list> operation described above.  Multiple levels of",
	"geographic resolution are available.");
    
    $ds2->define_node({ path => 'occs/diversity',
			place => 5,
			usage => [ "/occs/diversity.txt?base_name=Dinosauria^Aves&continent=NOA&count=genera" ],
			method => 'diversity',
			output => '1.2:occs:diversity',
			default_limit => 1000,
			max_age => 86400,
			summary => '1.2:occs:diversity:summary',
			title => 'Fossil diversity over time (full computation)' },
	"The operation B<C<occs/diversity>> returns a tabulation of fossil diversity over time,",
	"based on a selected set of occurrences. You can select the set of occurrences to be",
	"analyzed using any of the parameters that are",
	"valid for the L<occs/list|node:occs/list> operation.  This operation can take up",
	"a lot of server time, so if you just want to display a quick overview plot please",
	"use the L<occs/quickdiv|node:occs/quickdiv> operation.");
    
    $ds2->extended_doc({ path => 'occs/diversity' },
	"It is very important to note that the diversity statistics returned by this",
	"operation reflect only I<the fossil occurrences recorded in this database>, and",
	"not the entire fossil record.  Note also that any occurrences that",
	"are insufficiently resolved either temporally or taxonomically are ignored.",
	"If you wish to apply a different procedure for determining how to count such",
	"occurrences, we suggest that you use the L<occs/list|node:occs/list> operation",
	"instead and apply your procedure directly to the returned list of occurrences.",
	">The field names returned by this operation are derived from the following source:",
	"M. Foote. Origination and Extinction Components of Taxonomic Diversity: General Problems.",
	"I<Paleobiology>, Vol. 26(4). 2000.",
	"pp. 74-102. L<http://www.jstor.org/stable/1571654>.");
    
    $ds2->define_node({ path => 'occs/quickdiv',
			place => 6,
			usage => [ "/occs/quickdiv.txt?base_name=Dinosauria^Aves&continent=NOA&count=genera" ],
			method => 'quickdiv',
			output => '1.2:occs:quickdiv',
			default_limit => 1000,
			max_age => 86400,
			title => 'Fossil diversity over time (quick computation)' },
	"The operation B<C<occs/quickdiv>> returns a tabulation of fossil diversity over time,",
	"similar to that provided by L<occs/diversity|node:occs/diversity>.  It returns",
	"results much more quickly, but returns",
	"only the basic counts of distinct taxa appearing in each time interval.",
	"This operation is intended for quick overview plots; if you want to do",
	"detailed diversity analyses, we suggest using the L<occs/diversity|node:occs/diversity>",
	"operation instead, or downloading a L<list of occurrences|node:occs/list> and",
	"performing your own procedure to tabulate the diversity of taxa over time.");
    
    $ds2->define_node({ path => 'occs/checkdiv',
    			place => 6,
    			usage => [ "/occs/checkdiv.txt?base_name=Dinosauria^Aves&continent=NOA&count=genera&list=Santonian" ],
    			method => 'diversity',
    			arg => 'check',
    			output => '1.2:occs:checkdiv',
    			title => 'Fossil diversity over time (diagnostic)' },
    	"The operation B<C<occs/quickdiv>> provides a means of checking the taxa counted by the",
    	"L<occs/diversity|node:occs/diversity> operation. You can pass the same",
    	"parameters to this operation as you pass to the latter, but add either the B<C<diag>>",
	"or the B<C<list>> parameter. The former will show you how the relevant occurrences are",
	"being interpreted, while the latter will show you which taxonomic names were counted.");
    
    $ds2->define_node({ path => 'occs/taxa',
			place => 3,
			usage => [ "/occs/taxa.txt?base_name=Cetacea&interval=Miocene&show=attr",
				   "/occs/taxa.txt?strat=green river fm&rank=genus-order&show=attr" ],
			method => 'list_occs_taxa',
			output => '1.2:taxa:basic',
			optional_output => '1.2:occs:taxa_opt',
			summary => '1.2:occs:taxa_summary',
			default_limit => $taxa_limit,
			title => 'Taxonomy of fossil occurrences', },
	"The operation B<C<occs/taxa>> returns the taxonomic hierarchy of a selected",
	"set of fossil occurrences.",
	"You can select the set of occurrences to be analyzed using any of the parameters that are",
	"valid for the L<occs/list|node:occs/list> operation.  You can make requests using both",
	"both operations with identical parameters, which will give you both a list of",
	"occurrences and a summary tabulation by taxon.  If you include the block F<subcounts>,",
	"then each taxon record will include a count of the number of species, genera, etc.",
	"from the selected set of occurrences that are contained within that taxon.");
    
    $ds2->extended_doc({ path => 'occs/taxa' },
	"The result of this operation reports every taxon appearing in the selected set of",
	"occurrences, in hierarchical order.  It includes the number of occurrences",
	"specifically identified to each listed taxon, along with the total number of",
	"occurrences of the taxon including all subtaxa.",
	"It also includes the number of species, genera, families and orders within each",
	"taxon that appear within the selected set of occurrences.  The parent taxon",
	"identifier is also reported for each taxon, so that you are able to organize",
	"the result records into their proper hierarchy.",
	# [Added by Claude under the guidance of Michael McClennen]
	"If no base taxon is given, the occurrences of taxa that are not placed in the",
	"taxonomic hierarchy are listed after the rest of the tree, in order of name.");
    
    $ds2->define_node({ path => 'occs/prevalence',
			place => 8,
			usage => [ "/occs/prevalence.json?continent=noa&interval=mesozoic&limit=10" ],
			title => 'Most prevalent taxa',
			method => 'prevalence',
			max_age => 86400,
			output => '1.2:occs:prevalence',
			default_limit => 20},
	"The operation B<C<occs/prevalence>> returns a list of the most prevalent taxa",
	"(according to number of occurrences)",
	"from among the selected set of fossil occurrences.  These taxa will be phyla, classes,",
	"and/or orders, ",
	"depending upon the size of the list and the requested number of entries.",
	"Major taxa that are roughly at the level of classes may be included even if they are not",
	"not formally ranked at that level.",
	"Unlike most of the operations of this data service, the parameter C<limit> is",
	"significant in determining the elements of the result.  A",
	"larger limit will tend to show more subtaxa.");
    
    $ds2->define_node({ path => 'occs/strata',
			place => 9,
			usage => [ "/occs/strata.json?base_name=Cetacea&interval=Miocene&textresult" ],
			method => 'list_occs_strata',
			output => '1.2:strata:occs',
			optional_output => '1.2:strata:basic_map',
			title => 'Stratigraphy of fossil occurrences' },
	"The operation B<C<occs/strata>> returns information about the Geological Strata in",
	"which the selected set of fossil occurrences",
	"were found.  You can use the any of the parameters available with",
	"L<occs/list|node:occs/list>.");
    
    $ds2->define_node({ path => 'occs/refs',
			place => 10,
			usage => [ "/occs/refs.ris?base_name=Cetacea&interval=Miocene&textresult" ],
			title => 'Bibliographic references for fossil occurrences',
			method => 'list_occs_associated',
			arg => 'refs',
			allow_format => '+ris,-xml',
			output => '1.2:refs:basic',
			optional_output => '1.2:refs:output_map' },
	"The operation B<C<occs/refs>> returns information about the Bibliographic References",
	"associated with fossil occurrences. You can use any of the parameters available with",
	"L<occs/list|node:occs/list>.");
    
    $ds2->define_node({ path => 'occs/byref',
			place => 10,
			usage => [ "occs/byref.txt?base_name=Cetacea&interval=Miocene&textresult" ],
			title => "Occurrences grouped by bibliographic reference",
			method => 'list_occs',
			arg => 'byref',
			output => '1.2:occs:basic',
			optional_output => '1.2:occs:basic_map' },
	"The operation B<C<occs/byref>> returns information about multiple occurrences,",
	"selected with respect to some combination of",
	"the attributes of the occurrences and the attributes of the Bibliographic Reference(s)",
	"from which they were entered.  You can use this operation in",
	"conjunction with L<occs/refs|node:occs/refs> to show, for each selected reference,",
	"all of the occurrences entered from it, or all which meet certain criteria.");
   
    $ds2->define_node({ path => 'occs/taxabyref',
			place => 11,
			usage => [ "/occs/taxabyref.txt?base_name=Cetacea&interval=Miocene&textresult" ],
			title => 'Taxa associated with fossil occurrences grouped by bibliographic reference',
			method => 'list_occs_associated',
			arg => 'taxa',
			output => '1.2:taxa:reftaxa',
			optional_output => '1.2:taxa:mult_output_map' },
	"The operation B<C<occs/taxabyref>> returns information about the Taxonomic Names",
	"associated with the selected set of fossil occurrences,",
	"grouped according to the bibliographic",
	"reference in which they are mentioned.  You can use this operation in conjunction with",
	"L<node:occs/refs> to show, for each reference, all of the taxa entered from it that",
	"are associated with at least one occurrence from the selected set.");
    
    $ds2->define_node({ path => 'occs/opinions',
			place => 11,
			usage => [ "/occs/opinions.txt?base_name=Cetacea&interval=Miocene&textresult" ],
			title => 'Opinions for fossil occurrences',
			method => 'list_occs_associated',
			arg => 'opinions',
			default_limit => $ref_limit,
			output => '1.2:opinions:basic',
			optional_output => '1.2:opinions:output_map' },
	"The operation B<C<occs/opinions>> returns information about the Taxonomic Opinions",
	"associated with the selected set of Fossil Occurrences. You can use this operation",
	"to retrieve just the opinions relevant to any selected set of occurrences.");
    
    $ds2->define_node({ path => 'occs/display',
			place => 12,
			usage => [ "/occs/display.json?coll_id=1234" ],
			title => "Fossil occurrences for display by collection",
			method => 'list_occs_display',
			arg => 'display',
			output => '1.2:occs:display',
			optional_output => '1.2:occs:display_map',
		        ruleset => '1.2:occs:for_display' },
	"The operation B<C<occs/display>> returns information about Fossil Occurrences",
	"in the format necessary for display on a per-collection basis. It is intended",
	"to enable a frontend application to perform this activity.");
    
    # Collections.  These paths are used to fetch information about fossil
    # collections known to the database.
    
    $ds2->define_node({ path => 'colls',
			place => 1,
			title => 'Fossil Collections',
			role => 'PB2::CollectionData',
			use_cache => '1.2:colls' },
	"A fossil collection is somewhat loosely defined as a set of fossil occurrences that are",
	"co-located geographically and temporally. Each collection has a geographic location,",
	"stratigraphic context, and age estimate.");
    
    $ds2->define_node({ path => 'colls/single',
			place => 1,
			title => 'Single fossil collection',
			usage => [ "colls/single.json?id=50068&show=loc,stratext" ],
			before_operation_hook => 'prune_field_list',
			method => 'get_coll',
			output => '1.2:colls:basic',
			optional_output => '1.2:colls:basic_map' },
	"The operation B<C<colls/single>> returns information about a single collection,",
	"selected by its identifier.");
    
    $ds2->define_node({ path => 'colls/list',
			place => 2,
			title => 'List of fossil collections',
			usage => [ "colls/list.txt?base_name=Cetacea&interval=Miocene&show=ref,loc,stratext" ],
			before_operation_hook => 'prune_field_list',
			method => 'list_colls',
			output => '1.2:colls:basic',
			optional_output => '1.2:colls:basic_map' },
	"The operation B<C<colls/list>> returns information about one or more collections,",
	"selected according to the parameters you provide. You can select collections by",
	"taxonomy, geography,",
	"age, environment, and many other criteria. If you select the C<csv> or C<tsv>",
	"output format, the output you get will be very similar to the Classic",
	"collection download.");
    
    $ds2->define_node({ path => 'colls/matchlocal',
			place => 3,
			title => 'Search results for fossil collections',
			# [Changed by Claude under the guidance of Michael McClennen: the
			# example is for this operation. It was the one for colls/list.]
			usage => [ "colls/matchlocal.txt?base_name=Cetacea&interval=Miocene&show=ref" ],
			method => 'list_colls',
			arg => 'match',
			output => '1.2:colls:match',
			optional_output => '1.2:colls:match_map' },
	"The operation B<C<colls/matchlocal>> returns information about one or more",
	"collections, selected according",
	"to the parameters you provide. The parameters and output are tailored toward",
	"generating a list of search results.");
    
    $ds2->define_node({ path => 'colls/summary',
			place => 4,
			title => 'Geographic summary of fossil collections',
			usage => [ "colls/summary.json?lngmin=0.0&lngmax=15.0&latmin=0.0&latmax=15.0&level=2",
				   "config.json?show=clusters" ],
			max_age => 86400,
			method => 'summary',
			output => '1.2:colls:summary',
			optional_output => '1.2:colls:summary_map' },
	"The operation B<C<colls/summary>> is essentially the same as",
	"L<occs/geosum|node:occs/geosum>.  It summarizes the selected set",
	"of collections by mapping them into geographic clusters.",
	"Its purpose is to provide for the generation of maps displaying the geographic",
	"distribution of",
	"fossil collections.  You can specify any of the parameters that are available for the",
	"L<colls/list|node:colls/list> operation described above.  Multiple levels of",
	"geographic resolution are available.");
    
    $ds2->define_node({ path => 'colls/refs',
			place => 5,
			title => 'Bibliographic references for fossil collections',
			usage => [ "colls/refs.ris?base_name=Cetacea&interval=Miocene&show=comments&textresult" ],
			method => 'refs',
			allow_format => '+ris',
			output => '1.2:refs:basic',
			optional_output => '1.2:refs:output_map' },
	"The operation B<C<colls/refs>> returns information about the Bibliographic References",
	"associated with the selected set of Fossil Collections.",
	"You can pass identical filtering parameters to this operation",
	"and L<colls/byref|node:colls/byref>, which will give you both a list of collections",
	"and a list",
	"of the associated references.  However, the operation L<occs/refs|node:occs/refs> is",
	"much more flexible.  It allows you to retrieve taxonomy and specimen references",
	"as well as collection and occurrence references, and can report the number of taxa,",
	"occurrences, specimens,",
	"etc. entered from each record.  If you are looking for any of this information, you should",
	"use that operation instead.");
    
    $ds2->define_node({ path => 'colls/byref',
			place => 5,
			title => 'Collections grouped by bibliographic reference',
			# [Changed by Claude under the guidance of Michael McClennen: the
			# example is for this operation (it was the one for colls/refs),
			# and the argument 'byref' makes list_colls group the collections
			# by reference.]
			usage => [ "colls/byref.txt?base_name=Cetacea&interval=Miocene&show=ref" ],
			method => 'list_colls',
			arg => 'byref',
			output => '1.2:colls:basic',
			optional_output => '1.2:colls:basic_map' },
	"The operation B<C<colls/byref>> returns information about one or more collections,",
	"selected with respect to some combination of",
	"the attributes of the collections and the attributes of the Bibliographic Reference(s)",
	"from which they were entered.  You can use this operation in",
	"conjunction with L<colls/refs|node:colls/refs> to show, for each selected reference,",
	"all of the collections entered from it, or all which meet certain criteria.");
    
    # Strata.  These paths are used to fetch information about geological strata
    # known to the database.
    
    $ds2->define_node({ path => 'strata',
			place => 4,
			title => 'Geological Strata',
			role => 'PB2::CollectionData' },
	"Most of the fossil collections in the database are categorized by the formation",
	"from which each was collected, and many by group and member.");
    
    $ds2->define_node({ path => 'strata/list',
			place => 1,
			title => 'List of geological strata',
			usage => [ "strata/list.txt?lngmin=0&lngmax=15&latmin=0&latmax=15&rank=formation" ],
			method => 'list_coll_strata',
			output => '1.2:strata:basic',
			optional_output => '1.2:strata:basic_map' },
	"This operation returns information about geological strata selected by name, rank,",
	"and/or geographic location.");
    
    $ds2->define_node({ path => 'strata/auto',
			place => 2,
			title => 'Auto-completion for geological strata',
			usage => [ "strata/auto.json?name=aba&limit=10" ],
			max_age => 3600,
			method => 'strata_auto',
			default_limit => 10,
			output => '1.2:strata:auto' },
	"This operation returns a list of geological strata from the database that match the given",
	"prefix or partial name.  This can be used to implement auto-completion for strata names,",
	"and can be limited by geographic location if desired.");
    
    # Specimens and measurements.  These operations are used to fetch
    # information about specimens and associated measurements.
    
    $ds2->define_node({ path => 'specs',
			place => 1,
			title => 'Specimens and Measurements',
			role => 'PB2::SpecimenData' },
	"Many of the fossil occurrences in the database are based on specimens that can",
	"be examined and measured.  There are also specimens entered into the database",
	"for which no information was available as to the location and context in which",
	"they were found.");
    
    $ds2->define_node({ path => 'specs/single',
			place => 1,
			title => 'Single specimen',
			usage => [ "specs/single.json?id=1027&show=class,ecospace" ],
			method => 'get_specimen',
			output => '1.2:specs:basic',
			optional_output => '1.2:specs:basic_map' },
	"The operation B<C<specs/single>> returns information about a single fossil specimen,",
	"identified either by name or by identifier.");
    
    $ds2->define_node({ path => 'specs/list',
			place => 2,
			title => 'List of specimens',
			usage => [ "specs/list.txt?base_name=stegosauria" ],
			method => 'list_specimens',
			output => '1.2:specs:basic',
			optional_output => '1.2:specs:basic_map' },
	"The operation B<C<specs/list>> returns information about multiple specimens,",
	"selected according to the parameters you provide.",
	"Depending upon which output blocks you select, the response will contain some",
	"fields describing the specimens and some describing the occurrences and collections (if any)",
	"with which they are associated.");
    
    $ds2->define_node({ path => 'specs/refs',
			place => 3,
			title => 'Bibiographic references for specimens',
			method => 'list_specimens_associated',
			arg => 'refs',
			allow_format => '+ris,-xml',
			output => '1.2:refs:basic',
			optional_output => '1.2:refs:output_map' },
	"The operation B<C<specs/refs>> returns information about the bibliographic references",
	"associated with fossil specimens.",
	"You can pass identical filtering parameters to L<specs/byref|node:specs/byref> and to",
	"L<specs/refs|node:specs/refs>,",
	"which will give you both a list of occurrences and a list of the associated references.");
    
    $ds2->define_node({ path => 'specs/byref',
			place => 4,
			title => 'Specimens grouped by bibliographic reference',
			method => 'list_specimens',
			arg => 'byref',
			output => '1.2:specs:basic',
			optional_output => '1.2:specs:basic_map' },
	"The operation B<C<specs/byref>> returns information about multiple specimens, selected",
	"with respect to some combination of",
	"the attributes of the occurrences and the attributes of the bibliographic reference(s)",
	"from which they were entered.  You can use this operation in",
	"conjunction with L<specs/refs|node:specs/refs> to show, for each selected reference,",
	"all of the specimens entered from it, or all which meet certain criteria.");
    
    $ds2->define_node({ path => 'specs/measurements',
			place => 5,
			title => 'Measurements of specimens',
			method => 'list_measurements',
			output => '1.2:measure:basic',
		        optional_output => '1.2:measure:output_map' },
	"The operation B<C<specs/measurements>> returns information about the measurements",
	"associated with selected specimens.");
    
    $ds2->define_node({ path => 'specs/elements',
			place => 6,
			title => 'Specimen descriptive elements',
			method => 'list_elements',
			output => '1.2:specs:element',
			optional_output => '1.2:specs:element_map' },
	"The operation B<C<specs/elements>> returns lists of elements that can be used to",
	"describe specimens, for example 'bone', 'tooth', 'valve'.");
    
    # Taxa.  These paths are used to fetch information about biological taxa known
    # to the database.
    
    my $show = $ds2->special_param('show');
    
    $ds2->define_node({ path => 'taxa',
			place => 2,
			title => 'Taxonomic Names',
			role => 'PB2::TaxonData',
			output => '1.2:taxa:basic' },
	"The taxonomic names stored in the database are arranged hierarchically.",
	"Our tree of life is quite complete down to the class level, and reasonably complete",
	"down to the suborder level. Below that, coverage varies. Many parts of the tree have",
	"been completely entered, while others are sparser.");
    
    $ds2->define_node({ path => 'taxa/single',
			place => 1,
			title => 'Single taxon',
			usage => [ "taxa/single.json?id=txn:69296&show=attr",
				   "taxa/single.txt?name=Dascillidae" ],
			method => 'get_taxon',
			allow_format => '+xml',
			allow_vocab => '+dwc',
			optional_output => '1.2:taxa:single_output_map' },
	"This operation returns information about a single taxonomic name, specified either",
	"by name or by identifier.",
	">>Follow this link for more information on ",
	"L<the use of taxonomic names in this data service|node:general/taxon_names>.");
    
    $ds2->define_node({ path => 'taxa/list',
			place => 2,
			title => 'List of taxa',
			usage => [ "taxa/list.txt?id=69296&rel=all_children&show=ref",
				   "taxa/list.json?name=Dascillidae&rel=all_parents" ],
			method => 'list_taxa',
			default_limit => $taxa_limit,
			allow_format => '+xml',
			allow_vocab => '+dwc',
			optional_output => '1.2:taxa:mult_output_map' },
	"This operation returns information about multiple taxonomic names, selected according to",
	"the criteria you specify.  This operation could be used to query for all of the children",
	"or parents of a given taxon, among other operations.");
    
    $ds2->define_node({ path => 'taxa/refs',
			place => 7,
			title => 'Bibliographic references for taxa',
			usage => [ "taxa/refs.ris?base_name=Felidae&textresult" ],
			method => 'list_associated',
			arg => 'refs',
			default_limit => $ref_limit,
			allow_format => '+ris',
			output => '1.2:refs:basic',
			optional_output => '1.2:refs:output_map' },
	"This operation returns information about the bibliographic references associated with taxonomic names.",
	"You can pass identical filtering parameters to L<node:taxa/list> and to L<node:taxa/refs>,",
	"which will give you both a list of taxonomic names and a list of the associated references.");
    
    $ds2->define_node({ path => 'taxa/byref',
			place => 8,
			title => 'Taxa grouped by bibliographic reference',
			usage => [ "taxa/byref.txt?base_name=Felidae" ],
			method => 'list_associated',
			arg => 'taxa',
			output => '1.2:taxa:reftaxa',
			optional_output => '1.2:taxa:mult_output_map' },
	"This operation returns information about taxonomic names, grouped according to the bibliographic",
	"reference in which they are mentioned.  This is a companion operation to L<taxa/refs|node:taxa/refs>,",
	"and you can use the two together to retrieve a list of references and a list of taxa grouped by",
	"reference. You can then match the two lists using the L<reference_no/rid|#reference_no> field.",
	"For this reason, this operation takes all of the parameters that L<taxa/refs|node:taxa/refs> does.", 
	">>You can also use this operation simply to list the taxa mentioned in a given reference or a",
	"set of references selected by reference identifier, author, year of publication, etc.");
    
    $ds2->extended_doc({ path => 'taxa/byref' },
	"In database terminology, this operation is essentially a B<join> between the references table",
	"and the taxonomic name table. It basically selects a set of (taxonomic name, reference) tuples,",
	"orders them by reference identifier and secondarily according to the taxonomic hierarchy, and then",
	"returns a set of annotated",
	"taxon records. A given taxon may appear more than once, if it is mentioned in more than one",
	"reference. Each record contains the field L<reference_no|#reference_no> to indicate the relevant reference,",
	"and the field L<ref_type|#ref_type> to indicate the relationship(s) between the taxon and this",
	"particular reference.");
    
    $ds2->define_node({ path => 'taxa/opinions',
			place => 3,
			title => 'Opinions about taxa',
			usage => [ "taxa/opinions.json?base_name=Felidae" ],
			method => 'list_associated',
			default_limit => $ref_limit,
			arg => 'opinions',
			output => '1.2:opinions:basic',
			optional_output => '1.2:opinions:output_map' },
	"This operation returns information about the taxonomic opinions used to build the taxonomic",
	"hierarchy.  From all of the opinions entered into the database about a particular",
	"taxon, the most recent opinion that is stated with the most evidence is used to classify",
	"that taxon.  The others are considered to be superseded and are ignored.");
    
    $ds2->list_node({ list => 'taxa',
		      path => 'occs/taxa',
		      place => 4 });
    
    $ds2->define_node({ path => 'taxa/auto',
			place => 10,
			method => 'auto',
			title => 'Auto-completion for taxonomic names',
			usage => [ "taxa/auto.json?name=h. sap&limit=10",
				   "taxa/auto.json?name=cani&limit=10" ],
			max_age => 3600,
			allow_format => 'json',
			default_limit => 10,
			output => '1.2:taxa:auto' },
	"This operation returns a list of names matching the given prefix or partial name.",
	"You can use it for auto-completion of taxonomic names in a client application.");
    
    $ds2->define_node({ path => 'taxa/thumb',
			place => 11,
			title => 'Thumbnail images of lifeforms',
			usage => [ 'taxa/thumb.png?id=910',
				   'html:<img src="/data1.2/taxa/thumb.png?id=910">',
				   'taxa/thumb.json?id=910' ],
			method => 'get_image',
			arg => 'thumb',
			allow_format => '+png',
			max_age => 86400,
			output => '1.2:taxa:imagedata' },
	"This operation returns an image to represent the specified taxon, or else",
	"information about the image.  If the suffix is C<.png>, then the image content",
	"data is returned.  Otherwise, a descriptive record is returned in the specified format.",
	">These 64x64 thumbnail images are sourced from L<http://phylopic.org/>.",
	"If multiple images are available for a particular taxon, one has been arbitrarily selected.",
	"You can obtain image identifiers by including C<$show=img> with any taxonomic",
	"name query.");
    
    # $ds2->define_node({ path => 'taxa/icon',
    # 			place => 11,
    # 			title => 'Icon images of lifeforms',
    # 			usage => [ 'taxa/icon.png?id=910', 
    # 				   'html:<img src="/data1.2/taxa/icon.png?id=910">',
    # 				   'taxa/icon.json?id=910' ],
    # 			method => 'get_image',
    # 			arg => 'icon',
    # 			allow_format => '+png',
    # 			output => '1.2:taxa:imagedata' },
    # 	"This operation returns an image to represent the specified taxon, or else",
    # 	"information about the image.  If the suffix is C<.png>, then the image content",
    # 	"data is returned.  Otherwise, a descriptive record is returned in the specified format.",
    # 	">These 32x32 icon (blue silhouette) images are sourced from L<http://phylopic.org/>.",
    # 	"If multiple images are available for a particular taxon, one has been arbitrarily selected.",
    # 	"You can obtain image identifiers by including C<$show=img> with any taxonomic",
    # 	"name query.");
    
    # $ds2->define_node({ path => 'taxa/list_images',
    # 			title => 'List the available images of lifeforms',
    # 			output => '1.2:taxa:imagedata',
    # 			method => 'list_images' });
    
    # opinions
    
    $ds2->define_node({ path => 'opinions',
			place => 2,
			title => 'Taxonomic Opinions',
			role => 'PB2::TaxonData',
			output => '1.2:opinions:basic' },
	"The taxonomic hierarchy in our database is computed algorithmically based on a",
	"constantly growing set of taxonomic opinions.  These opinions are ranked",
	"by publication year and basis, yielding a 'consensus taxonomy' based on",
	"the latest research.");
    
    $ds2->define_node({ path => 'opinions/single',
			place => 1,
			title => 'Single opinion',
			usage => [ "opinions/single.json?id=1000&show=entname" ],
			method => 'get_opinion',
			optional_output => '1.2:opinions:output_map' },
	"This operation returns information about a single taxonomic opinion selected",
	"by identifier.");
    
    $ds2->define_node({ path => 'opinions/list',
			place => 2,
			title =>'List of opinions',
			# [Changed by Claude under the guidance of Michael McClennen: the
			# examples use the names of the parameters. 'created_since' and
			# 'author' are not accepted.]
			usage => [ "opinions/list.json?ops_created_after=7d",
				   "opinions/list.json?op_author=Osborn" ],
			method => 'list_opinions',
			default_limit => $ref_limit,
			optional_output => '1.2:opinions:output_map' },
	"This operation returns information about multiple taxonomic opinions, selected according to",
	"criteria other than taxon name.  This operation could be used to query for all of the opinions",
	"attributed to a particular author, or to show all of the recently entered opinions.");
    
    $ds2->list_node({ path => 'taxa/opinions',
		      place => 3,
		      list => 'other',
		      title => 'Opinions about taxa',
		      usage => [ "taxa/opinions.json?base_name=Felidae" ] },
	"This operation returns information about taxonomic opinions, selected by taxon name.");
    
    # Time scales and intervals.  These paths are used to fetch information about
    # geological time scales and time intervals known to the database.

    $ds2->define_node({ path => 'intervals',
			place => 3,
			role => 'PB2::IntervalData',
			output => '1.2:intervals:basic',
			default_limit => undef,
			title => 'Geological Time Intervals and Time Scales' },
	"The database lists almost every geologic time interval in current use, including the",
	"standard set established by the L<International Commission on Stratigraphy|http://www.stratigraphy.org/>",
	"(L<2013-01|http://www.stratigraphy.org/ICSchart/ChronostratChart2013-01.jpg>).");
    
    $ds2->define_node({ path => 'intervals/single',
			place => 1,
			title => 'Single geological time interval',
			usage => ["intervals/single.json?id=16",
				  "intervals/single.json?name=Triassic"],
			optional_output => '1.2:intervals:output_map',
			method => 'get' },
	"This operation returns information about a single interval, selected by identifier.");
    
    $ds2->define_node({ path => 'intervals/list',
			place => 2,
			title => 'List of geological time intervals',
			usage => ["intervals/list.txt?scale=1&type=period&order=name",
				  "intervals/list.json?min_ma=100&max_ma=150"],
			optional_output => '1.2:intervals:output_map',
			method => 'list' },
	"This operation returns information about multiple intervals, selected according to",
	"the parameters you provide.");
    
    $ds2->list_node({ path => 'timescales/single',
		      place => 3,
		      list => 'intervals' });
    
    $ds2->list_node({ path => 'timescales/list',
		      place => 4,
		      list => 'intervals' });
    
    $ds2->list_node({ path => 'timescales/diagram',
		      place => 5,
		      list => 'intervals' });
    
    $ds2->define_node({ path => 'timescales',
			role => 'PB2::IntervalData',
			output => '1.2:timescales:basic',
			default_limit => undef,
			title => 'Geological time scales' });
    
    $ds2->define_node({ path => 'timescales/single',
			place => 1,
			title => 'Single geological time scale',
			usage => "timescales/single.json?id=1",
			method => 'list_timescales',
			optional_output => '1.2:intervals:output_map',
			arg => 'single' },
	"This operation returns information about a single time scale, selected by identifier.");
    
    $ds2->define_node({ path => 'timescales/list',
			place => 2,
			title => 'List of geological time scales',
			usage => "timescales/list.json?all_records",
			optional_output => '1.2:intervals:output_map',
			method => 'list_timescales' },
	"This operation returns information about multiple time scales.",
        "To get a list of all of the available scales, use this path with no parameters.");

    
    $ds2->define_node({ path => 'timescales/diagram',
			place => 3,
			title => 'Diagram of geological times scales',
			usage => 'timescales/diagram.json?id=1',
			output => '1.2:timescales:diagram',
			method => 'diagram_timescales' },
	"This operation returns an HTML table expression that displays the",
	"intervals from the specified timescale in chronological order.");
    
    # People.  These paths are used to fetch the names of database contributors.

    $ds2->define_node({ path => 'people',
			place => 11,
			title => 'Database Contributors',
			role => 'PB2::PersonData',
			default_limit => undef,
			output => '1.2:people:basic',
		        optional_output => '1.2:people:basic_map' },
	"The operations in this category list the names of people who contributed",
	"data to the database.");
    
    $ds2->define_node({ path => 'people/single', 
			place => 1,
			title => 'Single database contributor',
			method => 'get_person' },
	# [Changed by Claude under the guidance of Michael McClennen: the contributor is
	# given by identifier only; the operation does not accept a name.]
	"This operation returns information about a single database contributor,",
	"specified by identifier.");
    
    $ds2->define_node({ path => 'people/me',
			place => 2,
			# [Changed by Claude under the guidance of Michael McClennen: a
			# typo in the title is fixed.]
			title => 'Currently logged-in user',
			method => 'get_person',
		        arg => 'loggedin' },
	"If this operation is executed by somebody who is logged in to the database,",
	"it returns the name and identifier of that person. This can be used by a",
	"web application to determine the database identifier corresponding to its user.");
    
    # [Changed by Claude under the guidance of Michael McClennen: the node has a title,
    # which the list of operations shows in place of its path.]
    
    $ds2->define_node({ path => 'people/list',
			place => 3,
			title => 'List of database contributors',
			method => 'list' },
	# [Changed by Claude under the guidance of Michael McClennen: the operation does
	# not require a login, which the text said it did.]
	"This operation returns lists of database contributors, selected according to",
	"the specified criteria.");
    
    # $ds2->define_node({ path => 'people/auto',
    # 			method => 'people_auto',
    # 			default_limit => 10,
    # 			usage => "people/auto?name=smi" },
    # 	"This operation is used for auto-completion of database contributor names.",
    # 	"It returns a list of people whose last name begins with the specified string.",
    # 	"The default limit is 10, unless overridden.");

    
    # Bibliographic References

    $ds2->define_node({ path => 'refs',
			place => 5,
			title => 'Bibliographic References',
			role => 'PB2::ReferenceData',
			allow_format => '+ris',
			allow_vocab => '+bibjson',
			default_limit => $ref_limit,
			output => '1.2:refs:basic',
		        optional_output => '1.2:refs:output_map' },
	"Each fossil occurrence, collection, specimen, taxonomic name, and opinion in the database is",
	"associated with one or more bibliographic references, identifying the source from",
	"which this information was entered.");
    
    $ds2->define_node({ path => 'refs/single',
			place => 1,
			title => 'Single Bibliographic Reference',
			usage => "refs/single.json?id=6930&show=both",
			method => 'get' },
	"The operation B<C<refs/single>> returns information about a single",
	"Bibliographic Reference, selected by its identifier");
    
    $ds2->define_node({ path => 'refs/list',
			place => 2,
			title => 'List of Bibliographic References',
			usage => "refs/list.txt?ref_author=Sepkoski",
			method => 'list' },
	"The operation B<C<refs/list>>returns information about lists of",
	"Bibliographic References, selected according to the parameters you provide");
    
    $ds2->list_node({ path => 'occs/refs',
		      list => 'refs',
		      place => 3,
		      title => 'References for Fossil Occurrences',
		      usage => "occs/refs.ris?base_name=Cetacea&interval=Eocene&textresult" },
	"The operation B<C<occs/refs>> returns information about the references from which the",
	"selected occurrences were entered.");
    
    $ds2->list_node({ path => 'colls/refs',
		      list => 'refs',
		      place => 3,
		      title => 'References for Fossil Collections' },
	"The operation B<C<colls/refs>> returns information about the references from which",
	"the selected collections were entered.");
    
    $ds2->list_node({ path => 'specs/refs',
		      list => 'refs',
		      place => 3,
		      title => 'References for Fossil Specimens',
		      usage => "specs/refs.ris?base_name=Cetacea&interval=Eocene&textresult" },
	"The operation B<C<specs/refs>> returns information about the references from which the",
	"selected specimens were entered.");
    
    $ds2->list_node({ path => 'taxa/refs',
		      list => 'refs',
		      place => 5,
		      title => 'References for taxonomic names' },
	"The operation B<C<taxa/refs>> returns information about the references from which",
	"the selected taxonomic names were entered.");    
    
    # [Removed by Claude under the guidance of Michael McClennen: the commented-out nodes
    # 'places', 'places/single', and 'places/list', whose module PB2::PlaceData was
    # obsolete and has been deleted.]
    
    # Educational resources
    
    $ds2->define_node({ path => 'eduresources',
    			title => 'Educational resources',
			place => 9,
    			role => 'PB2::ResourceData' },
    	"The database also includes information about educational resources",
    	"that are relevant to its mission. These are used to populate a",
    	"page on our main website.");
    
    $ds2->define_node({ path => 'eduresources/single',
    			title => "Single educational resource",
    			place => 1,
			usage => [ "eduresources/single.json?id=edr:1" ],
    			output => '1.2:eduresources:basic',
    			optional_output => '1.2:eduresources:optional_output',
    			method => 'get_resource' },
    	"The operation B<C<eduresources/single>> returns information about a single",
	"educational resource record, specified by identifier.");
    
    $ds2->define_node({ path => 'eduresources/list',
    			title => "List of educational resources",
    			place => 2,
			# [Changed by Claude under the guidance of Michael McClennen: the
			# example gives 'all_records'. Without a parameter, the operation
			# gets a 400 response.]
			usage => [ "eduresources/list.json?all_records" ],
    			output => '1.2:eduresources:basic',
    			optional_output => '1.2:eduresources:optional_output',
    			method => 'list_resources' },
    	"The operation B<C<eduresources/list>> returns information about one or more",
	# [Changed by Claude under the guidance of Michael McClennen: the operation
	# requires a login. The text said that without one it returned the active
	# resources.]
	"educational resource records, selected according to the query parameters.",
	"This operation requires you to be logged in to the database. Unless you have",
	"the B<Educational Resources> special permission, you will only be able to see",
	"records that you originally submitted. The active resources are available",
	"to everyone through L<eduresources/active|node:eduresources/active>.");
    
    $ds2->define_node({ path => 'eduresources/active',
    			title => "Active educational resources",
    			place => 3,
			usage => [ "eduresources/active.json" ],
    			output => '1.2:eduresources:basic',
    			optional_output => '1.2:eduresources:optional_output',
			output_override => 'larkin',
			allow_format => '+larkin',
    			method => 'list_resources',
    		        arg => 'active' },
    	"The operation B<C<eduresources/active>> returns a list of active educational",
	"resource records, selected according to the query parameters.");
    
    $ds2->define_node({ path => 'eduresources/inactive',
			title => "Inactive educational resources",
			place => 3,
			usage => [ "eduresources/inactive.json" ],
			output => '1.2:eduresources:basic',
			optional_output => '1.2:eduresources:optional_output',
			method => 'list_resources',
			arg => 'inactive' },
	"The operation B<C<eduresources/inactive>> returns a list of inactive educational",
	"resource records, selected according to the query parameters.",
	"This operation requires you to be logged in to the database. Unless",
	"you have the B<Educational Resources> special permission, you will only",
	"be able to see records that you originally submitted.");
    
    # Functions that used to be carried out by the larkin data service and the archiver data
    # service.
    
    $ds2->define_node({ path => 'stats',
			title => 'Database Statistics',
			place => 13,
			role => 'PB2::Statistics' },
	"Statistical summaries of database information");
    
    $ds2->define_node({ path => 'stats/frontend',
			title => 'Statistics for the frontend website',
			place => 1,
			ruleset => '1.2:larkin_stats',
			default_format => 'larkin',
			allow_format => 'larkin,json,csv,tsv,txt',
			method => 'larkin_stats' },
	"This operation replaces the /larkin/stats/ operations handled by the",
	"old larkin dataservice. It provides information in the legacy format, for",
	"use by the frontend website code.");

    $ds2->define_node({ path => 'eduresources/tags',
			title => 'Educational Resource Tags',
			place => 4,
			output => '1.2:eduresources:tag',
			allow_format => '+larkin',
			method => 'list_tags' },
	"This operation returns a list of the tags available to categorize",
	"educational resources.");

    $ds2->define_node({ path => 'frontend',
			title => 'Support for Frontend Applications',
			place => 12,
			role => 'PB2::Statistics' },
	"Auxiliary operations to support the frontend B<Navigator> application and others.");

    $ds2->define_node({ path => 'frontend/app-state',
			title => 'Save or retrieve Navigator application state',
			place => 1,
			allow_format => '+larkin',
			allow_method => '+POST',
			method => 'app_state' },
	"This operation can be used to save (with POST) or retrieve (with GET)",
	"the application state for Navigator. In fact, it can be used to save",
	"state for any frontend application.");
    
    $ds2->define_node({ path => 'pubs',
			title => 'Research Publications',
			place => 8,
			role => 'PB2::PublicationData' },
	"Research papers that make major use of data from this database",
	"can be submitted for consideration as official publications. The",
	"operations in this section provide a list of official publication",
	"records and information about individual records.");
    
    $ds2->define_node({ path => 'pubs/single',
			title => 'Single research publication',
			place => 1,
			output => '1.2:pubs:basic',
			optional_output => '1.2:pubs:optional_output',
			allow_format => '+larkin',
			method => 'get_publication' },
	"This operation returns information about a single research publication",
	"specified by its identifier.");
    
    $ds2->define_node({ path => 'pubs/list',
			title => 'List of research publications',
			place => 2,
			output => '1.2:pubs:basic',
			optional_output => '1.2:pubs:optional_output',
			allow_format => '+larkin',
			method => 'list_publications' },
	"This operation returns information about lists of research publications.",
	"The default is to return the entire official publication list.");
    
    $ds2->define_node({ path => 'archives',
			title => 'Data Archives',
			place => 9,
			role => 'PB2::ArchiveData' },
	"Database members can archive data downloads, preserving them on",
	"the server so that they or others can later retrieve the exact same",
	"result set. This facility can be used to document the research process.",
	"Additionally, you can request that a DOI be generated for significant",
	"archives so that they can be quoted in research papers.");
    
    $ds2->define_node({ path => 'archives/single',
			title => 'Single data archive',
			place => 1,
			output => '1.2:archives:basic',
			optional_output => '1.2:archives:optional_output',
			allow_format => '+larkin',
			method => 'get_archive' },
	"This operation returns information about a single data archive,",
	"specified by its identifier.");
    
    $ds2->define_node({ path => 'archives/retrieve',
			title => 'Content of a data archive',
			place => 1,
			method => 'retrieve_archive' },
	"This operation returns the content of a data archive,",
	"specified by its identifier. The content, format, and vocabulary of",
	"each archive is set when the archive is created.");
    
    $ds2->define_node({ path => 'archives/list',
			arg => 'all',
			title => 'List of data archives',
			place => 2,
			output => '1.2:archives:basic',
			optional_output => '1.2:archives:optional_output',
			allow_format => '+larkin',
			method => 'list_archives' },
	"This operation returns information about lists of data archives,",
	"selected according to the request parameters.");
    
    $ds2->define_node({ path => 'archives/public',
			arg => 'public',
			title => 'List of public data archives',
			place => 3,
			output => '1.2:archives:basic',
			optional_output => '1.2:archives:optional_output',
			allow_format => '+larkin',
			method => 'list_archives'},
	"This operation returns information about public data archives,",
	"selected according to the request parameters.");
		      
    # The following paths are used for miscellaneous documentation
    
    $ds2->define_node({ path => 'general',
			title => 'General documentation',
			doc_default_template => 'default.tt' },
	"This page lists general documentation about how to use the data service.");
    
    $ds2->define_node({ path => 'general/identifiers',
			title => 'Record identifiers and record numbers',
			place => 1 },
	"Records retrieved from the data service can be identified either by using the",
	"numeric identifiers from the underlying database records (i.e. 'occurrence_no'),",
	"or using an extended identifier syntax.");

    $ds2->define_node({ path => 'general/authentication',
			title => 'Authentication to the Database',
			place => 1 },
	"Use of the data entry operations requires prior authentication to the database.");
    
    $ds2->define_node({ path => 'general/taxon_names',
			title => 'Specifying taxonomic names',
		        place => 1 },
	"The data service accepts taxonomic names using several different parameters,",
	"and there are modifiers that you can add in order to precisely specify",
	"which taxa you are interested in.");
    
    $ds2->define_node({ path => 'general/taxon_ranks',
			title => 'List of taxonomic ranks',
			place => 1 },
	"The data service accepts and displays taxonomic ranks in either of two forms: text and",
	"numeric.");
    
    $ds2->define_node({ path => 'general/ecotaph',
			title => 'Ecological and taphonomic vocabulary',
			place => 1 },
	"The ecology of organisms and the taphonomy of their fossil remains are described",
	"by several different data fields with an associated vocabulary.");
    
    $ds2->define_node({ path => 'general/datetime',
		      title => 'Specifying dates and times',
		      place => 2 },
	"You can retrieve records based on when they were modified and/or created.");
    
    $ds2->define_node({ path => 'general/references',
			title => 'Bibliographic references',
			place => 3 },
	"Each piece of data entered into the database is linked to the bibliographic reference from which it was entered.");
    
    $ds2->define_node({ path => 'general/basis_precision',
			title => 'Basis and precision of coordinates',
			place => 4 },
	"The basis and precision of geographic locations is specified by a set of code values.");
    
    $ds2->define_node({ path => 'special',
			ruleset => '1.2:special_params',
			title => 'Special parameters' },
	"There are a number of special parameters which you can use with almost any data service",
	"operation. These constrain or alter the response in various ways.");
    
    $ds2->define_node({ path => 'formats',
			title => 'Output formats and Vocabularies' },
	"You can get the results of query operations in a variety of formats, and with the",
	"field names expressed in any of the available vocabularies.");
    
    $ds2->list_node({ path => 'formats',
		      list => 'general',
		      place => 5,
		      title => 'Formats and Vocabularies' });
    
    $ds2->list_node({ path => 'special',
		      list => 'general',
		      place => 6,
		      title => 'Special Parameters' });
    
    $ds2->define_node({ path => 'formats/json',
			title => 'JSON format' });

    # $ds2->define_node({ path => 'formats/xml',
    # 			title => 'XML format' });
    
    $ds2->define_node({ path => 'formats/text',
			title => 'Text formats' });
    
    $ds2->define_node({ path => 'formats/ris',
			title => "RIS format" });
    
    $ds2->define_node({ path => 'formats/png',
			title => 'PNG format' });
    
    $ds2->define_node( { path => 'formats/larkin',
			 title => 'Larkin format' });
    
    
    # And finally, stylesheets and such
    
    $ds2->define_node({ path => 'css',
			file_dir => 'css' });
    
    $ds2->define_node({ path => 'images',
			file_dir => 'images' });
    
    $ds2->define_node({ path => 'js',
			file_dir => 'js' });

    # Now initialize the data entry nodes.
    
    PBEntry::initialize($ds2);
};

1;
