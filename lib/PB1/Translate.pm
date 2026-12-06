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

our (@EXPORT_OK) = qw(v12_execute);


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

1;
