# 
# ReferenceData
# 
# A class that returns information from the PaleoDB database about
# bibliographic references.
# 
# [Changed by Claude under the guidance of Michael McClennen: data1.1 rework. The
# operations run the data1.2 code, so the old query code was removed.]
# 
# Author: Michael McClennen

use strict;

package PB1::ReferenceData;

use HTTP::Validate qw(:validators);
use PB1::Translate;		# [Added by Claude under the guidance of Michael McClennen]

our (@REQUIRES_ROLE) = qw(PB1::CommonData);

use Moo::Role;


# initialize ( )
# 
# This routine is called by the data service to initialize this class.

sub initialize {
    
    my ($class, $ds) = @_;
    
    # Start by defining an output map.
    
    $ds->define_output_map('1.1:refs:output_map' =>
	{ value => 'comments' },
	    "Include any additional comments associated with this reference",
	{ value => 'formatted' },
	    "If this option is specified, show the formatted reference instead of",
	    "the individual fields.",
	{ value => 'both' },
	    "If this option is specified, show both the formatted reference and",
	    "the individual fields",
	{ value => 'ent', maps_to => '1.1:common:ent' },
	    "The identifiers of the people who authorized, entered and modified this record",
	{ value => 'entname', maps_to => '1.1:common:entname' },
	    "The names of the people who authorized, entered and modified this record",
	{ value => 'crmod', maps_to => '1.1:common:crmod' },
	    "Include the creation and modification times for this record");
    
    # Output sets:
    
    $ds->define_set('1.1:refs:reftype' =>
	{ value => 'auth' },
	    "An authority reference gives the original source for a taxonomic name",
	{ value => 'class' },
	    "A classification reference is the source for a classification opinion",
	{ value => 'opin' },
	    "An opinion reference is the source for an opinion that is not used for",
	    "classification because it is not the most recent",
	{ value => 'occ' },
	    "An occurrence reference is the source for a fossil occurrence",
	{ value => 'prim' },
	    "A primary collection reference is marked as the primary source for a fossil collection",
	{ value => 'coll' },
	    "A collection reference is an additional source for a fossil collection");
    
    # Then some output blocks:
    
    # One block for the reference routes themselves.
    
    $ds->define_block( '1.1:refs:basic' =>
      { select => ['r.reference_no', 'r.comments as r_comments',
		   'r.author1init as r_ai1', 'r.author1last as r_al1', 'r.author2init as r_ai2', 
		   'r.author2last as r_al2', 'r.otherauthors as r_oa', 'r.pubyr as r_pubyr', 
		   'r.reftitle as r_reftitle', 'r.pubtitle as r_pubtitle', 
		   'r.editors as r_editors', 'r.pubvol as r_pubvol', 'r.pubno as r_pubno', 
		   'r.firstpage as r_fp', 'r.lastpage as r_lp', 'r.publication_type as r_pubtype', 
		   'r.language as r_language', 'r.doi as r_doi'],
	tables => ['r'] },
      { set => 'formatted', from => '*', code => \&format_reference },
      { set => 'ref_type', from => '*', code => \&set_reference_type },
      { output => 'reference_no', com_name => 'oid' }, 
	  "Numeric identifier for this document reference in the database",
      { output => 'record_type', com_name => 'typ', com_value => 'ref', value => 'reference' },
	  "The type of this object: 'ref' for a document reference",
      { output => 'ref_type', com_name => 'rtp' },
	  "The type of reference represented by this object.  This field will only appear",
	  "in the result of queries for occurrence, collection, or taxonomic referenes.",
	  "Values can include one or more of the following, as a comma-separated list:", 
	  $ds->document_set('1.1:refs:reftype'),
      { output => 'associated_records', com_name => 'rct' },
	  "The number of records (occurrences, taxa, etc. depending upon which URL path you used) associated with this reference",
      { output => 'formatted', com_name => 'ref', if_block => 'formatted,both' },
	  "Formatted reference",
      { output => 'r_ai1', com_name => 'ai1', pbdb_name => 'author1init', not_block => 'formatted' },
	  "First initial of the first author",
      { output => 'r_al1', com_name => 'al1', pbdb_name => 'author1last', not_block => 'formatted' },
	  "Last name of the second author",
      { output => 'r_ai2', com_name => 'ai2', pbdb_name => 'author2init', not_block => 'formatted' },
	  "First initial of the second author",
      { output => 'r_al2', com_name => 'al2', pbdb_name => 'author2last', not_block => 'formatted' },
	  "Last name of the second author",
      { output => 'r_oa', com_name => 'oau', pbdb_name => 'otherauthors', not_block => 'formatted' },
	  "The names of the remaining authors",
      { output => 'r_pubyr', com_name => 'pby', pbdb_name => 'pubyr', not_block => 'formatted' },
	  "The year in which the document was published",
      { output => 'r_reftitle', com_name => 'tit', pbdb_name => 'reftitle', not_block => 'formatted' },
	  "The title of the document",
      { output => 'r_pubtitle', com_name => 'pbt', pbdb_name => 'pubtitle', not_block => 'formatted' },
	  "The title of the publication in which the document appears",
      { output => 'r_editors', com_name => 'eds', pbdb_name => 'editors', not_block => 'formatted' },
	  "Names of the editors, if any",
      { output => 'r_pubvol', com_name => 'vol', pbdb_name => 'pubvol', not_block => 'formatted' },
	  "The volume number, if any",
      { output => 'r_pubno', com_name => 'num', pbdb_name => 'pubno', not_block => 'formatted' },
	  "The series number within the volume, if any",
      { output => 'r_fp', com_name => 'pgf', pbdb_name => 'firstpage', not_block => 'formatted' },
	  "First page number",
      { output => 'r_lp', com_name => 'pgl', pbdb_name => 'lastpage', not_block => 'formatted' },
	  "Last page number",
      { output => 'r_pubtype', com_name => 'pty', pbdb_name => 'publication_type', not_block => 'formatted' },
	  "Publication type",
      { output => 'r_language', com_name => 'lng', pbdb_name => 'language', not_block => 'formatted' },
	  "Language",
      { output => 'r_doi', com_name => 'doi', pbdb_name => 'doi' },
	  "The DOI for this document, if known",
      { output => 'r_comments', com_name => 'cmt', pbdb_name => 'comments', if_block => 'comments' },
	  "Additional comments about this reference, if any");
    
    # Then blocks for other classes to use when including one or more
    # references into other output.
    
    $ds->define_block('1.1:refs:primary' =>
      { select => ['r.author1init as r_ai1', 'r.author1last as r_al1', 'r.author2init as r_ai2', 
		   'r.author2last as r_al2', 'r.otherauthors as r_oa', 'r.pubyr as r_pubyr', 
		   'r.reftitle as r_reftitle', 'r.pubtitle as r_pubtitle', 
		   'r.editors as r_editors', 'r.pubvol as r_pubvol', 'r.pubno as r_pubno', 
		   'r.firstpage as r_fp', 'r.lastpage as r_lp', 'r.publication_type as r_pubtype', 
		   'r.language as r_language', 'r.doi as r_doi'],
	tables => ['r'] },
      { set => 'ref_text', from => '*', code => \&format_reference },
      { output => 'ref_text', pbdb_name => 'primary_reference', dwc_name => 'associatedReferences', 
	com_name => 'ref' },
	  "The primary reference associated with this record (as formatted text)");

    $ds->define_block('1.1:refs:all' =>
      { select => ['r.author1init as r_ai1', 'r.author1last as r_al1', 'r.author2init as r_ai2', 
		   'r.author2last as r_al2', 'r.otherauthors as r_oa', 'r.pubyr as r_pubyr', 
		   'r.reftitle as r_reftitle', 'r.pubtitle as r_pubtitle', 
		   'r.editors as r_editors', 'r.pubvol as r_pubvol', 'r.pubno as r_pubno', 
		   'r.firstpage as r_fp', 'r.lastpage as r_lp', 'r.publication_type as r_pubtype', 
		   'r.language as r_language', 'r.doi as r_doi'],
	tables => ['r'] },
      { set => 'ref_list', append => 1, from => '*', code => \&format_reference },
      { set => 'ref_list', append => 1, from => 'sec_refs', code => \&format_reference },
      { output => 'ref_list', pbdb_name => 'all_references', dwc_name => 'associatedReferences', 
	com_name => 'ref', text_join => '|||' },
	  "All references associated with this record (as formatted text)");
    
    # Then rulesets.
    
    $ds->define_set('1.1:refs:order' =>
	{ value => 'author' },
	    "Results are ordered alphabetically by the name of the primary author (last, first)",
	{ value => 'author.asc', undocumented => 1 },
	{ value => 'author.desc', undocumented => 1 },
	{ value => 'year' },
	    "Results are ordered by the year of publication",
	{ value => 'year.asc', undocumented => 1 },
	{ value => 'year.desc', undocumented => 1 },
	{ value => 'pubtitle' },
	    "Results are ordered alphabetically by the title of the publication",
	{ value => 'pubtitle.asc', undocumented => 1 },
	{ value => 'pubtitle.desc', undocumented => 1 },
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
	    "This is only useful when querying for references associated with occurrences, taxa, etc.",
	{ value => 'rank.asc', undocumented => 1 },
	{ value => 'rank.desc', undocumented => 1 });
    
    $ds->define_ruleset('1.1:refs:display' =>
	{ optional => 'show', valid => $ds->valid_set('1.1:refs:output_map'), list => ',' },
	    "Indicates additional information to be shown along",
	    "with the basic record.  The value should be a comma-separated list containing",
	    "one or more of the following values:",
	    $ds->document_set('1.1:refs:output_map'),
	{ ignore => 'level' });
    
    $ds->define_ruleset('1.1:refs:specifier' => 
	{ param => 'id', valid => POS_VALUE, alias => 'ref_id' },
	    "A unique number identifying the reference to be selected");
    
    $ds->define_ruleset('1.1:refs:selector' =>
	{ param => 'id', valid => POS_VALUE, alias => 'ref_id', list => ',' },
	    "A list of one or more reference identifiers, separated by commas.  You can",
	    "use this parameter to get information about a specific list of references,",
	    "or to filter a known list against other criteria.");
    
    $ds->define_ruleset('1.1:refs:filter' =>
    	{ param => 'author', valid => ANY_VALUE },
    	    "Select only references for which any of the authors matches the specified name",
    	{ param => 'primary', valid => ANY_VALUE },
    	    "Select only references for which the primary author matches the specified name",
    	{ param => 'year', valid => MATCH_VALUE(qr{^\d{4}$|^-\d{4}$|^\d{4}\s*(-\s*\d{4})?$}),
    	  error => "the value of {param} must a range of years, with either bound optional ('2010-' is okay); found {value}" },
    	    "Select only references published in the specified year",
    	{ param => 'pubtitle', valid => ANY_VALUE },
    	    "Select only references that involve the specified publication");
    
    $ds->define_ruleset('1.1:refs:single' => 
    	{ require => '1.1:refs:specifier' },
    	{ allow => '1.1:refs:display' },
    	{ allow => '1.1:special_params' },
    	"^You can also use any of the L<special parameters|node:special>");
    
    $ds->define_ruleset('1.1:refs:list' =>
	"You B<must> include at least one of the following parameters:",
    	{ allow => '1.1:refs:selector' },
	{ allow => '1.1:refs:filter' },
	{ allow => '1.1:common:select_crmod' },
	{ allow => '1.1:common:select_ent' },
	{ require_any => ['1.1:refs:selector', '1.1:refs:filter', 
			  '1.1:common:select_crmod', '1.1:common:select_ent'] },
	"You can also specify any of the following parameters:",
    	{ allow => '1.1:refs:display' },
	{ optional => 'order', valid => '1.1:refs:order', split => ',', no_set_doc => 1 },
	    "Specifies the order in which the results are returned.  You can specify multiple values",
	    "separated by commas, and each value may be appended with C<.asc> or C<.desc>.  Accepted values are:",
	    $ds->document_set('1.1:refs:order'),
	    ">If no order is specified, the results are sorted alphabetically according to",
	    "the name of the primary author.",
    	{ allow => '1.1:special_params' },
    	"^You can also use any of the L<special parameters|node:special>",
	">If the parameter C<order> is not specified, the results are sorted alphabetically by",
	"the name of the primary author.");
}



# get_ref_v12 ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Answer
# refs/single by running the data1.2 operation refs/single. An identifier that is not
# found gives an empty result.

sub get_ref_v12 {
    
    my ($request) = @_;
    
    my %params = ( extids => 'no', ref_id => $request->clean_param('id') );
    
    PB1::Translate::v12_refs_params($request, \%params);
    
    my $r2 = PB1::Translate::v12_list_execute($request, 'refs/single.json', \%params) or return;
    
    if ( my $r = $r2->{main_record} )
    {
	PB2::CommonData::process_entnames($r2, $r) if $request->has_block('entname');
	$request->{main_record} =
	    PB1::Translate::v12_reference_record($r, $request->has_block('comments'));
    }
    
    return 1;
}


# list_refs_v12 ( )
# 
# [Added by Claude under the guidance of Michael McClennen: data1.1 rework.] Answer
# refs/list by running the data1.2 operation refs/list. Data1.1 sorted the references by
# first author unless another order was given.

sub list_refs_v12 {
    
    my ($request) = @_;
    
    my $valid = $request->{valid};
    my %params = ( extids => 'no' );
    
    my @ids = $request->clean_param_list('id');
    $params{ref_id} = join(',', @ids) if @ids;
    
    PB1::Translate::v12_refs_params($request, \%params);
    
    foreach my $p ( qw(created_before created_after modified_before modified_after
		       authorized_by entered_by modified_by touched_by) )
    {
	my $v = $valid->value($p);
	next unless defined $v && $v ne '';
	$v = join(',', @$v) if ref $v eq 'ARRAY';
	$v =~ s/^'(.*)'$/$1/;
	$params{"refs_$p"} = $v;
    }
    
    my @order = map { s/^year/pubyr/r } $request->clean_param_list('order');
    $params{order} = @order ? join(',', @order) : 'author';
    
    PB1::Translate::v12_special_params($request, \%params);
    
    my $r2 = PB1::Translate::v12_list_execute($request, 'refs/list.json', \%params) or return;
    
    PB1::Translate::v12_take_refs($request, $r2);
    
    return 1;
}


# format_reference ( )
# 
# Generate a reference string for the given record.  This relies on the
# fields "r_al1", "r_ai1", "r_al2", "r_ai2", "r_ao", "r_pubyr", "r_reftitle",
# "r_pubtitle", "r_pubvol", "r_pubno".
# 

sub format_reference {

    my ($request, $row) = @_;
    
    my $markup = $request->clean_param('markrefs');
    
    # First format the author string.  This includes stripping extra periods
    # from initials and dealing with "et al" where it occurs.
    
    my $ai1 = $row->{r_ai1} || '';
    my $al1 = $row->{r_al1} || '';
    
    $ai1 =~ s/\.//g;
    $ai1 =~ s/([A-Za-z])/$1./g;
    
    my $auth1 = $ai1;
    $auth1 .= ' ' if $ai1 ne '' && $al1 ne '';
    $auth1 .= $al1;
    
    my $ai2 = $row->{r_ai2} || '';
    my $al2 = $row->{r_al2} || '';
    
    $ai2 =~ s/\.//g;
    $ai2 =~ s/([A-Za-z])/$1./g;
    
    my $auth2 = $ai2;
    $auth2 .= ' ' if $ai2 ne '' && $al2 ne '';
    $auth2 .= $al2;
    
    my $auth3 = $row->{r_ao} || '';
    
    $auth3 =~ s/\.//g;
    $auth3 =~ s/\b(\w)\b/$1./g;
    
    # Then construct the author string
    
    my $authorstring = $auth1;
    
    if ( $auth2 =~ /et al/ )
    {
	$authorstring .= " $auth2";
    }
    elsif ( $auth2 ne '' && $auth3 ne '' )
    {
	$authorstring .= ", $auth2";
	if ( $auth3 =~ /et al/ )
	{
	    $authorstring .= " $auth3";
	}
	else
	{
	    $authorstring .= ", and $auth3";
	}
    }
    elsif ( $auth2 )
    {
	$authorstring .= " and $auth2";
    }
    
    # Now start building the reference with authorstring, publication year,
    # reference title and publication title
    
    my $longref = $authorstring;
    
    if ( $authorstring ne '' )
    {
	$longref .= '.' unless $authorstring =~ /\.$/;
	$longref .= ' ';
    }
    
    my $pubyr = $row->{r_pubyr} || '';
    
    if ( $pubyr ne '' )
    {
	$longref .= "$pubyr. ";
    }
    
    my $reftitle = $row->{r_reftitle} || '';
    
    if ( $reftitle ne '' )
    {
	$longref .= $reftitle;
	$longref .= '.' unless $reftitle =~ /\.$/;
	$longref .= ' ';
    }
    
    my $pubtitle = $row->{r_pubtitle} || '';
    my $editors = $row->{r_editors} || '';
    
    if ( $pubtitle ne '' )
    {
	my $pubstring = $markup ? "<i>$pubtitle</i>" : $pubtitle;
	
	if ( $editors =~ /,| and / )
	{
	    $pubstring = " In $editors (eds.), $pubstring";
	}
	elsif ( $editors )
	{
	    $pubstring = " In $editors (ed.), $pubstring";
	}
	
	$longref .= $pubstring . " ";
    }
    
    # Now add volume and page number information if available
    
    my $pubvol = $row->{r_pubvol} || '';
    my $pubno = $row->{r_pubno} || '';
    
    if ( $pubvol ne '' || $pubno ne '' )
    {
	$longref .= '<b>' if $markup;
	$longref .= $pubvol if $pubvol ne '';
	$longref .= "($pubno)" if $pubno ne '';
	$longref .= '</b>' if $markup;
    }
    
    my $fp = $row->{r_fp} || '';
    my $lp = $row->{r_lp} || '';
    
    if ( ($pubvol ne '' || $pubno ne '') && ($fp ne '' || $lp ne '') )
    {
	$longref .= ':';
	$longref .= $fp if $fp ne '';
	$longref .= '-' if $fp ne '' && $lp ne '';
	$longref .= $lp if $lp ne '';
    }
    
    return $longref if $longref ne '';
    return;
}


# set_reference_type ( )
# 
# Set the ref_type field for a reference record.  This is based on fields
# such as 'is_auth', etc.

sub set_reference_type {
    
    my ($request, $record) = @_;
    
    my @types;
    
    if ( $record->{is_auth} )
    {
	push @types, 'auth';
    }
    
    if ( $record->{is_class} )
    {
	push @types, 'class';
    }
    
    if ( $record->{is_opinion} && ! $record->{is_class} )
    {
	push @types, 'opin';
    }
    
    if ( $record->{is_occ} )
    {
	push @types, 'occ';
    }
    
    if ( $record->{is_primary} )
    {
	push @types, 'prim';
    }
    
    elsif ( $record->{is_coll} )
    {
	push @types, 'coll';
    }
    
    push @types, 'ref' unless @types;
    
    return join(',', @types);
}

1;
