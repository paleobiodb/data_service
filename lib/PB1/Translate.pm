# 
# PB1::Translate
# 
# Routines for answering data1.1 requests with the data1.2 code. A data1.1 operation
# translates its parameters, runs the corresponding data1.2 operation on an internal
# request object, and converts the result into the records that the data1.1 output
# blocks expect.
# 
# [Added by Claude under the guidance of Michael McClennen, for the data1.1 rework; see
# data11-mapping-spec.md.]

use strict;

package PB1::Translate;

use Scalar::Util qw(weaken);
use Carp qw(croak);

use Exporter 'import';

our (@EXPORT_OK) = qw(v12_execute v12_special_params v12_list_execute v12_take_result
		      v12_refs_params v12_take_refs v12_reference_record);


# v12_execute ( request, path, params )
# 
# Run the data1.2 operation at $path (for example 'taxa/single.json'), with the
# parameters given by the hashref $params. This is done on a new request object
# linked to the same outer (Dancer) request as $request, which is the data1.1 request.
# Return the data1.2 request object after the operation method has run, so that its
# result is in 'main_record', 'main_result' or 'main_sth'. Any warnings it generated
# are added to $request. Errors are thrown just as they would be by the data1.2
# operation itself.

sub v12_execute {
    
    my ($request, $path, $params) = @_;
    
    my $ds2 = $PBData::ds2;
    
    croak "v12_execute: data service 1.2 is not defined" unless ref $ds2;
    
    # Create the request object. The path determines the node and the output format.
    # The raw parameters must be stored after the object is created, because Moo drops
    # constructor arguments that are not attributes. If they are missing,
    # configure_request reads the parameters of the outer request instead.
    
    my $r2 = Web::DataService::Request->new({ ds => $ds2,
					      outer => $request->outer,
					      path => $path,
					      http_method => 'GET' });
    
    $r2->{raw_params} = $params;
    
    weaken($r2->{outer}) if ref $r2->{outer};
    
    my $node_path = $r2->node_path;
    
    croak "v12_execute: '$path' is not a data1.2 operation"
	unless $r2->{is_node_path} && $ds2->node_has_operation($node_path);
    
    # Enable the hooks defined for this node, as Web::DataService::execute_request
    # does.
    
    if ( ref $ds2->{hook_enabled} eq 'HASH' )
    {
	foreach my $hook_name ( keys %{$ds2->{hook_enabled}} )
	{
	    if ( my $hook_list = $ds2->node_attr($node_path, $hook_name) )
	    {
		$r2->{hook_enabled}{$hook_name} = $hook_list;
	    }
	}
    }
    
    # Validate the parameters, then set up the output configuration. The data1.2
    # operation methods need this, because they check which output blocks were
    # selected.
    
    $ds2->configure_request($r2);
    
    bless $r2, $ds2->execution_class($ds2->node_attr($node_path, 'role'));
    
    $r2->output_vocab('pbdb') unless $r2->output_vocab;
    
    $ds2->_setup_output($r2);
    
    $ds2->_call_hooks($r2, 'before_operation_hook')
	if $r2->{hook_enabled}{before_operation_hook};
    
    # Run the operation method. The after_operation_hook must be called even if it
    # throws an exception. If the result is a statement handle, which is read while the
    # output is generated, the hook must wait until the output is complete, as it does
    # in data1.2: it may drop a table, which cannot be done while the statement's rows
    # are still being read ("Commands out of sync"). So it becomes a hook of the data1.1
    # request, which is called at that point.
    
    my $method = $ds2->node_attr($node_path, 'method');
    my $arg = $ds2->node_attr($node_path, 'arg');
    
    eval { $r2->$method($arg) };
    
    my $error = $@;
    
    if ( $r2->{hook_enabled}{after_operation_hook} )
    {
	if ( ! $error && $r2->{main_sth} )
	{
	    # The list of hooks may be the node's own configuration, so a new one is
	    # made rather than adding to it.
	    
	    my $hooks = $request->{hook_enabled}{after_operation_hook};
	    my @hooks = ref $hooks eq 'ARRAY' ? @$hooks : defined $hooks ? ($hooks) : ();
	    
	    $request->{hook_enabled}{after_operation_hook} =
		[ @hooks, sub { $ds2->_call_hooks($r2, 'after_operation_hook') } ];
	}
	
	else
	{
	    $ds2->_call_hooks($r2, 'after_operation_hook');
	}
    }
    
    die $error if $error;
    
    $request->add_warning($r2->warnings);
    
    return $r2;
}


# v12_special_params ( request, params )
# 
# Add to the hash $params the special parameters of the data1.1 request $request that
# affect the query: the limit, the offset, and whether to count the records found.

sub v12_special_params {
    
    my ($request, $params) = @_;
    
    my $limit = $request->result_limit;
    my $offset = $request->result_offset;
    
    $params->{limit} = $limit if defined $limit;
    $params->{offset} = $offset if $offset;
    $params->{rowcount} = 1 if $request->display_counts;
}


# v12_list_execute ( request, path, params )
# 
# Run the data1.2 operation $path with the parameters $params, and return the data1.2
# request. A name that is not found gives an empty result, as in data1.1, rather than an
# error.

sub v12_list_execute {
    
    my ($request, $path, $params) = @_;
    
    my $r2 = eval { v12_execute($request, $path, $params) };
    
    # A 404 error may be an exception object or a plain string such as "404\n".
    
    if ( my $error = $@ )
    {
	return if ref $error && $error->{code} && $error->{code} eq '404';
	return if ! ref $error && $error =~ /^404\b/;
	die $error;
    }
    
    return $r2;
}


# v12_take_result ( request, r2, convert )
# 
# Let the data1.1 request $request take over the result of the data1.2 request $r2,
# which may be a list of records or a statement handle that is read while the output is
# generated. The routine $convert is called on each record just before it is output, as
# a before_record_hook.

sub v12_take_result {
    
    my ($request, $r2, $convert) = @_;
    
    $request->{v12_request} = $r2;
    $request->{main_result} = $r2->{main_result} if $r2->{main_result};
    $request->{main_sth} = $r2->{main_sth} if $r2->{main_sth};
    $request->{result_count} = $r2->{result_count} if defined $r2->{result_count};
    $request->{offset_handled} = 1 if $r2->{offset_handled};
    $request->{main_sql} = $r2->{main_sql};
    
    $request->{hook_enabled}{before_record_hook} = [ $convert ];
}


# v12_refs_params ( request, params )
# 
# Add to the hash $params the data1.2 counterparts of the data1.1 parameters 'show',
# 'author', 'primary', 'year' and 'pubtitle', for the operations that list references.
# Data1.2 always selects the comments, so the data1.1 value 'comments' needs no
# counterpart (see v12_reference_record).

sub v12_refs_params {
    
    my ($request, $params) = @_;
    
    my $valid = $request->{valid};
    
    my %SHOW_MAP = ( formatted => 'formatted', both => 'both', ent => 'ent',
		     entname => 'entname', crmod => 'crmod' );
    
    my @show = grep { $_ } map { $SHOW_MAP{$_} } $request->clean_param_list('show');
    
    $params->{show} = join(',', @show) if @show;
    
    my %FILTER_MAP = ( author => 'ref_author', primary => 'ref_primary', year => 'ref_pubyr',
		       pubtitle => 'pub_title' );
    
    foreach my $p ( keys %FILTER_MAP )
    {
	my $v = $valid->value($p);
	$params->{$FILTER_MAP{$p}} = $v if defined $v && $v ne '';
    }
}


# v12_take_refs ( request, r2, keep_comments )
# 
# Let the data1.1 request $request take over the reference records found by the data1.2
# request $r2, converting each one as it is output. The comments are kept if
# $keep_comments is true or the request has 'show=comments'. They affect only the RIS
# format, which outputs them whenever they are present; the other formats output them
# only with 'show=comments'. In data1.1, occs/refs always gave them in RIS, and taxa/refs
# never did.

sub v12_take_refs {
    
    my ($request, $r2, $keep_comments) = @_;
    
    my $entname = $request->has_block('entname');
    my $comments = $keep_comments || $request->has_block('comments');
    
    v12_take_result($request, $r2, sub {
	my ($request, $record) = @_;
	PB2::CommonData::process_entnames($r2, $record) if $entname;
	v12_reference_record($record, $comments);
    });
}


# v12_reference_record ( record, comments )
# 
# Convert a raw reference record from data1.2 into the one the data1.1 output blocks
# expect. The data1.1 block computes 'ref_type' from flags, which are set here from the
# data1.2 codes: A (authority) and V (variant) count as authority, C as classification,
# U (an opinion not used for classification) as opinion, O as occurrence, P as primary
# collection reference, and Q as collection reference. If $comments is false, the
# comments are removed, so that the RIS format does not output them either.

sub v12_reference_record {
    
    my ($r, $comments) = @_;
    
    my $type = $r->{ref_type} || '';
    
    $r->{is_auth} = 1 if $type =~ /[AV]/;
    $r->{is_class} = 1 if $type =~ /C/;
    $r->{is_opinion} = 1 if $type =~ /U/;
    $r->{is_occ} = 1 if $type =~ /O/;
    $r->{is_primary} = 1 if $type =~ /P/;
    $r->{is_coll} = 1 if $type =~ /Q/;
    
    # Most data1.2 operations call the editors 'r_editor', but taxa/refs uses the data1.1
    # name. The comments are output only with 'show=comments', which the caller checks.
    
    $r->{r_editors} //= $r->{r_editor};
    delete $r->{r_comments} unless $comments;
    
    $r->{authorizer_name} = $r->{authorizer};
    $r->{enterer_name} = $r->{enterer};
    $r->{modifier_name} = $r->{modifier};
    
    return $r;
}

1;
