#  
# ResourceData
# 
# A role that returns information from the PaleoDB database about a single
# educational resource or a category of educational resources.
# 
# Author: Michael McClennen

use strict;

use lib '..';

package PB2::ResourceData;

use HTTP::Validate qw(:validators);

use TableDefs qw(%TABLE);
use ResourceDefs; # qw($RESOURCE_ACTIVE $RESOURCE_QUEUE $RESOURCE_IMAGES $RESOURCE_TAG_NAMES $RESOURCE_TAGS);
use ExternalIdent qw(VALID_IDENTIFIER generate_identifier);
use TableData qw(complete_output_block);

use Carp qw(carp croak);

use Moo::Role;


our (@REQUIRES_ROLE) = qw(PB2::CommonData PB2::Authentication);

our ($RESOURCE_IDFIELD, $RESOURCE_IMG_DIR, $RESOURCE_IMG_PATH);

our (%TAG_VALUE, %TAG_NAME, %TAG_COUNT);

sub initialize {

    my ($class, $ds) = @_;
    
    # Value sets
    
    $ds->define_set('1.2:eduresources:status' =>
	{ value => 'active' },
	    "An active resource is one that is visible on the Resources page",
	    "of this website.",
	{ value => 'changes' },
	    "A resource with this status is active, but changes have been made to the",
	    "record in the queue table that have not been copied to the active table.",
	    "The status of an active record is set to this value automatically if any",
	    "changes are made to it.",
	{ value => 'pending' },
	    "A pending resource is one that is not currently active on the Resources page,",
	    "and has not yet been reviewed for possible activation.",
	{ value => 'inactive' },
	    "An inactive resource is one that has been reviewed, and the reviewer did",
	    "not choose to activate it.",
	{ value => 'deleted' },
	    "A resource that has just been deleted from the database is reported",
	    "with this status code. Subsequent queries will return a Not Found error.");
    
    $ds->define_set('1.2:eduresources:enterer' =>
	{ value => 'me' },
	    "Select only records that were entered by the current requestor.",
	{ value => 'auth' },
	    "Select only records that were entered by the current requestor",
	    "or one of their authorized enterers.");
    
    # Optional output
    
    $ds->define_output_map('1.2:eduresources:optional_output' =>
	{ value => 'image', maps_to => '1.2:eduresources:image_data' },
	    "The image data, if any, associated with this record.",
	{ value => 'ent', maps_to => '1.2:common:ent' },
	    "The identifiers of the people who authorized, entered and modified this record",
	{ value => 'entname', maps_to => '1.2:common:entname' },
	    "The names of the people who authorized, entered and modified this record",
        { value => 'crmod', maps_to => '1.2:common:crmod' },
	    "The C<created> and C<modified> timestamps for the collection record");
    
    # Output blocks
    
    $ds->define_block('1.2:eduresources:basic' =>
	{ output => 'eduresource_no', com_name => 'oid' },
	    "The unique identifier of this record in the database.",
	{ set => '*', code => \&process_record},
	{ output => '_label', com_name => 'rlb', if_tag => 'entry' },
	    "For data entry operations, this field will report the record",
	    "label value, if any, that was submitted with each record.",
	# [Changed by Claude under the guidance of Michael McClennen: the status is reported
	# in every response, not only for data entry operations. It is the status of the
	# resource itself, which the resource manager uses to sort the resources into its
	# lists, and not the status of a data entry operation.]

	{ output => 'status', com_name => 'sta' },
	    "The status will be one of the following codes:",
	    $ds->document_set('1.2:eduresources:status'),
	{ output => 'submitted_by', com_name => 'sub' },
	    "The name of the person who submitted this resouce.");
    
    $ds->define_block('1.2:eduresources:larkin' =>
	{ output => 'id', data_type => 'pos' },
	    "The unique identifier of this record in the database.",
	{ set => '*', code => \&process_larkin},
	{ output => 'title' },
	{ output => 'description' },
	{ output => 'url' },
	{ output => 'is_video', data_type => 'pos' },
	{ output => 'author' },
	{ output => 'created_on' },
	{ output => 'image', always => 1 },
	{ output => 'tags' });
    
    $ds->define_block('1.2:eduresources:tag' =>
	{ output => 'id', com_name => 'oid', data_type => 'mix' },
	{ output => 'name', com_name => 'nam' },
	{ output => 'resources', com_name => 'nrs', data_type => 'pos' });
    
    $ds->define_block('1.2:eduresources:image_data' =>
	{ select => 'edi.image_data', tables => 'edi' },
	{ output => 'image_data', com_name => 'image_data' },
	    "The image data, if any, associated with this record. If it was properly",
	    "uploaded, it should be encoded in base64.");
    
    # Rulesets
    
    $ds->define_ruleset('1.2:eduresources:specifier' =>
	{ param => 'eduresource_id', valid => VALID_IDENTIFIER('EDR'), alias => 'id' },
	    "Return the educational resource record corresponding to the specified identifier");
    
    $ds->define_ruleset('1.2:eduresources:selector' =>
	{ param => 'all_records', valid => FLAG_VALUE },
	    "If this parameter is specified, then all records in the database",
	    "will be returned, subject to any other parameters that are also specified.",
	{ param => 'eduresource_id', valid => VALID_IDENTIFIER('EDR'), alias => 'id', list => ',' },
	    "Return the educational resource record(s) corresponding to the specified",
	    "identifier(s). You can specify more than one, as a comma-separated list.",
	{ param => 'status', valid => '1.2:eduresources:status', list => ',' },
	    "Return only resource records with the specified status or statuses.",
	{ param => 'enterer', valid => '1.2:eduresources:enterer' },
	    "If this parameter is specified, then only resources created by the requestor",
	    "are shown. Accepted values include:",
	{ param => 'title', valid => ANY_VALUE },
	    "Return only records with the given word or phrase in the title",
	{ param => 'tag', valid => ANY_VALUE, list => ',' },
	    "Return only records associated with the specified tag or tags. You can",
	    "specify either the integer identifiers or the tag names.",
	{ param => 'keyword', valid => ANY_VALUE, list => ',' },
	    "Return only records associated with the given keyword(s). You can",
	    "specify more than one, as a comma-separated list. Only records",
	    "with all of the listed keywords will be returned.");
    
    $ds->define_ruleset('1.2:eduresources:single' =>
	{ require => '1.2:eduresources:specifier' },
	{ optional => 'active', valid => FLAG_VALUE },
	    "If this parameter is included, then the active version of the record is",
	    "returned if one exists, and a 'not found' error otherwise. If this parameter",
	    "is not included, or is included with the value C<B<no>>, then the master",
	    "version of the record is returned (if one exists).",
	{ optional => 'SPECIAL(show)', valid => '1.2:eduresources:optional_output' },
    	{ allow => '1.2:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request");
    
    $ds->define_ruleset('1.2:eduresources:list' =>
	{ require => '1.2:eduresources:selector' },
	{ optional => 'active', valid => FLAG_VALUE },
	    "If this parameter is included, then the active version of the record is",
	    "returned if one exists, and a 'not found' error otherwise. If this parameter",
	    "is not included, or is included with the value C<B<no>>, then the master",
	    "version of the record is returned (if one exists).",
	{ optional => 'SPECIAL(show)', valid => '1.2:eduresources:optional_output' },
    	{ allow => '1.2:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request");
    
    $ds->define_ruleset('1.2:eduresources:active' =>
	{ allow => '1.2:eduresources:selector' },
	{ optional => 'SPECIAL(show)', valid => '1.2:eduresources:optional_output' },
    	{ allow => '1.2:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request");
    
    # [Added by Claude under the guidance of Michael McClennen: the ruleset for
    # eduresources/inactive. Without it, no parameter was accepted, and every request got
    # a 400 response.]
    
    $ds->define_ruleset('1.2:eduresources:inactive' =>
	{ allow => '1.2:eduresources:selector' },
	{ optional => 'SPECIAL(show)', valid => '1.2:eduresources:optional_output' },
    	{ allow => '1.2:special_params' },
	"^You can also use any of the L<special parameters|node:special> with this request");
    
    $RESOURCE_IDFIELD = $ds->config_value('eduresources_idfield') || 'id';
    $RESOURCE_IMG_DIR = $ds->config_value('eduresources_img_dir');
    $RESOURCE_IMG_PATH = $ds->config_value('eduresources_img_path');
    
    die "You must provide a configuration value for 'eduresources_active' and 'eduresources_tags'"
	unless $TABLE{RESOURCE_ACTIVE} && $TABLE{RESOURCE_TAGS};
    
    my $dbh = $ds->get_connection;
    
    complete_output_block($ds, $dbh, '1.2:eduresources:basic', 'RESOURCE_QUEUE');
}


sub get_resource {
    
    my ($request) = @_;
    
    # Get a database handle by which we can make queries.
    
    my $dbh = $request->get_connection;
    
    # Make sure we have a valid id number.
    
    my $id = $request->clean_param('eduresource_id');
    
    die "400 Bad identifier '$id'\n" unless $id and $id =~ /^\d+$/;
    
    # Determine if we are asked to show the active version of the resource record or the master
    # version.
    
    my $active = $request->clean_param('active');
    
    # If the user is not logged in, only show information about the active version.
    
    unless ( $active )
    {
	my $perms = $request->authenticate;
	$active = 1 unless $perms->role ne 'none';
	
	# [Added by Claude under the guidance of Michael McClennen: a user who may view
	# only their own submissions is shown the active version of anyone else's, as
	# someone who is not logged in is. Every logged-in user was shown the master
	# version of any record, with the submitter's email address.]
	
	if ( ! $active && $perms->check_table_permission('RESOURCE_QUEUE', 'view') ne 'view' )
	{
	    my ($enterer_no, $enterer_id) = $dbh->selectrow_array("
		SELECT enterer_no, enterer_id FROM $TABLE{RESOURCE_QUEUE}
		WHERE eduresource_no = $id");
	    
	    my $own = ($perms->enterer_no && $enterer_no && $enterer_no eq $perms->enterer_no) ||
		($perms->user_id && $enterer_id && $enterer_id eq $perms->user_id);
	    
	    $active = 1 unless $own;
	}
    }
    
    # Delete unnecessary output fields, and select the enterer id if appropriate.
    
    $request->delete_output_field('_label');
    
    if ( $request->has_block('1.2:common:ent') || $request->has_block('1.2:common:entname') )
    {
	$request->add_output_blocks('main', '1.2:common:ent_guest');
    }
    
    # Determine which fields and tables are needed to display the requested
    # information.
    
    $request->substitute_select( cd => 'edr' );
    # $request->check_entname($TABLE{RESOURCE_QUEUE} => 'edr');
    
    my $tables = $request->tables_hash;
    
    # If the 'strict' parameter was given, make sure we haven't generated any
    # warnings. Also check whether we should generate external identifiers.
    
    $request->strict_check;
    $request->extid_check;
    
    # Determine the necessary joins.
    
    my ($join_list) = $request->generate_join_list($request->tables_hash, $active);
    
    my $extra_fields = $request->select_string;
    $extra_fields = ", $extra_fields" if $extra_fields;
    
    # Generate the main query.
    
    # [Changed by Claude under the guidance of Michael McClennen: the status of an active
    # resource is given, from the queue table, as for the others.]
    
    if ( $active )
    {
	$request->{main_sql} = "
	SELECT edr.*, edq.status, group_concat(distinct tg.tag_id) as tags $extra_fields
	FROM $TABLE{RESOURCE_ACTIVE} as edr
		left join $TABLE{RESOURCE_TAGS} as tg on tg.resource_id = edr.$RESOURCE_IDFIELD
		left join $TABLE{RESOURCE_QUEUE} as edq on edr.$RESOURCE_IDFIELD = edq.eduresource_no
		$join_list
        WHERE edr.$RESOURCE_IDFIELD = $id
	GROUP BY edr.$RESOURCE_IDFIELD";
    }
    
    else
    {
	$request->{main_sql} = "
	SELECT edr.*, act.image as active_image, edi.eduresource_no as has_image $extra_fields
	FROM $TABLE{RESOURCE_QUEUE} as edr
		left join $TABLE{RESOURCE_IMAGES} as edi using (eduresource_no)
		left join $TABLE{RESOURCE_ACTIVE} as act on edr.eduresource_no = act.$RESOURCE_IDFIELD
		$join_list
        WHERE edr.eduresource_no = $id
	GROUP BY edr.eduresource_no";
    }
    
    print STDERR "$request->{main_sql}\n\n" if $request->debug;
    
    $request->{main_record} = $dbh->selectrow_hashref($request->{main_sql});
    
    # Return an error response if we couldn't retrieve the record.
    
    die "404 Not found\n" unless $request->{main_record};
    
    return 1;
}


sub list_resources {
    
    my ($request, $arg) = @_;
    
    # Get a database handle by which we can make queries.
    
    my $dbh = $request->get_connection;
    
    my $active; $active = 1 if ($arg && $arg eq 'active') || $request->clean_param('active');
    
    # If this is a larkin request, then call the appropriate method.

    if ( $active && $request->output_format eq 'larkin' )
    {
	return $request->larkin_resources($dbh);
    }
    
    # If the user is not logged in, only show information about active resources. If we are asked
    # for anything but active resources, return a 401 error.
    
    my $perms;
    
    unless ( $active )
    {
	$perms = $request->require_authentication('RESOURCE_QUEUE', "Login Required");
    }
    
    # Generate a list of filter expressions.
    
    my $tables = $request->tables_hash;
    
    my @filters;
    
    if ( my @id_list = $request->safe_param_list('eduresource_id') )
    {
	my $primary_key = $active ? $RESOURCE_IDFIELD : 'eduresource_no';
	my $id_string = join(',', @id_list);
	push @filters, "edr.$primary_key in ($id_string)";
    }
    
    if ( my @status_list = $request->safe_param_list('status', 'SELECT_NONE') )
    {
	my $status_string = join("','", @status_list);
	my $status_table = $active ? 'edq' : 'edr';
	push @filters, "$status_table.status in ('$status_string')";
    }

    # [Added by Claude under the guidance of Michael McClennen: eduresources/inactive
    # selects the inactive resources, as documented. It selected the same records as
    # eduresources/list.]
    
    if ( $arg && $arg eq 'inactive' )
    {
	push @filters, "edr.status = 'inactive'";
    }
    
    # If we have 'post' but not 'view' permission on the table, then implicitly select only those
    # records entered by the user.
    
    my $enterer = $request->clean_param('enterer');
    # [Changed by Claude under the guidance of Michael McClennen: the table is given by
    # its specifier. Its name was given, so the permission was always 'none' and this
    # never applied.]
    
    $enterer = 'me' if $perms && $perms->check_table_permission('RESOURCE_QUEUE', 'view') eq 'own';
    
    if ( $enterer )
    {
	$perms ||= $request->authenticate($TABLE{RESOURCE_QUEUE});
	
	# [Changed by Claude under the guidance of Michael McClennen: each clause is added
	# only if the user has a nonzero enterer number or a login identifier. The quoted
	# value was tested, which is true even for '0', so that a user without an enterer
	# number was shown every record whose enterer number is 0. The clauses are put in
	# parentheses, since they are joined to the other filters with 'and'.]
	
	if ( $enterer eq 'me' )
	{
	    my $enterer_no = $dbh->quote($perms->enterer_no);
	    my $user_id = $dbh->quote($perms->user_id);
	    
	    my @clauses;
	    
	    push @clauses, "edr.enterer_no = $enterer_no" if $perms->enterer_no;
	    push @clauses, "edr.enterer_id = $user_id" if $perms->user_id;
	    push @clauses, "edr.enterer_no = -1" unless @clauses;
	    
	    my $filter_str = join(' or ', @clauses);
	    push @filters, "($filter_str)";
	}
	
	elsif ( $enterer eq 'auth' )
	{
	    my $enterer_no = $dbh->quote($perms->enterer_no);
	    my $user_id = $dbh->quote($perms->user_id);
	    
	    my @clauses;
	    
	    push @clauses, "edr.enterer_no = $enterer_no" if $perms->enterer_no;
	    push @clauses, "edr.authorizer_no = $enterer_no" if $perms->enterer_no;
	    push @clauses, "edr.enterer_id = $user_id" if $perms->user_id;
	    push @clauses, "edr.enterer_no = -1" unless @clauses;
	    
	    my $filter_str = join(' or ', @clauses);
	    push @filters, "($filter_str)";
	}
	
	else
	{
	    push @filters, "edr.authorizer_no = -1";	# select nothing
	}
    }
    
    # Check for other filter parameters.
    
    # [Changed by Claude under the guidance of Michael McClennen: the title matches if it
    # contains the given word or phrase, as documented. It had to match the whole title.]
    
    if ( my $title = $request->clean_param('title') )
    {
	my $quoted = $dbh->quote("%${title}%");
	push @filters, "edr.title like $quoted";
    }
    
    if ( my @tags = $request->clean_param_list('tag') )
    {
	$request->cache_tag_values();
	my @tag_ids;
	
	foreach my $t ( @tags )
	{
	    # [Changed by Claude under the guidance of Michael McClennen: a tag identifier
	    # is accepted with the prefix 'etg:', as eduresources/tags gives it in JSON.]
	    
	    if ( $t =~ /^(?:etg:)?(\d+)$/i )
	    {
		push @tag_ids, $1;
	    }
	    
	    elsif ( $TAG_VALUE{lc $t} )
	    {
		push @tag_ids, $TAG_VALUE{lc $t};
	    }
	    
	    else
	    {
		$request->add_warning("unknown resource tag '$t'");
	    }
	}
	
	my $id_string = join(',', @tag_ids) || '-1';
	
	push @filters, "edt.tag_id in ($id_string)";
	$tables->{edt} = 1;
    }
    
    # [Changed by Claude under the guidance of Michael McClennen: each keyword is quoted,
    # with the special characters of regular expressions escaped. It was put into the
    # query as given, so that a quote got a 500 response and the value could change the
    # query. A record must contain every keyword, in its title or description, as
    # documented; it was selected if it contained any of them.]
    
    if ( my @keywords = $request->clean_param_list('keyword') )
    {
	my @kwfilters;
	
	foreach my $k (@keywords)
	{
	    (my $pattern = $k) =~ s/([^\w\s])/\\$1/g;
	    my $quoted = $dbh->quote("\\b$pattern\\b");
	    
	    push @kwfilters, "(edr.title rlike $quoted or edr.description rlike $quoted)";
	}
	
	push @kwfilters, "edr.title = 'SELECT_NOTHING'" unless @kwfilters;

	push @filters, '(' . join(' and ', @kwfilters) . ')';
    }
    
    # Make sure that we have either one filter expression or 'all_records' was selected or else
    # that we are listing active resources.
    
    unless ( @filters || $request->clean_param('all_records') || $arg )
    {
	die $request->exception(400, "Bad request");
    }
    
    push @filters, "1=1" unless @filters;
    
    # Delete unnecessary output fields, and select the enterer id if appropriate.
    
    $request->delete_output_field('_label');

    if ( $request->has_block('1.2:common:ent') || $request->has_block('1.2:common:entname') )
    {
	$request->add_output_blocks('main', '1.2:common:ent_guest');
    }
    
    # Determine which fields and tables are needed to display the requested
    # information.
    
    $request->substitute_select( mt => 'edr', cd => 'edr' );
    
    # If the 'strict' parameter was given, make sure we haven't generated any
    # warnings. Also check whether we should generate external identifiers.
    
    $request->strict_check;
    $request->extid_check;
    
    # If a query limit has been specified, modify the query accordingly.
    
    my $limit = $request->sql_limit_clause(1);
    
    # If we were asked to count rows, modify the query accordingly
    
    my $calc = $request->sql_count_clause;
    
    # Determine the necessary joins.
    
    my ($join_list) = $request->generate_join_list($tables, $active);
    
    my $filter_string = join( q{ and }, @filters );
    
    my $extra_fields = $request->select_string;
    $extra_fields = ", $extra_fields" if $extra_fields;

    # Remove fields that don't exist in the active table, if we are doing an active-table query.

    if ( $active && $extra_fields )
    {
	$extra_fields =~ s/, *edr.(?:modifier_no|enterer_no)//g;
    }
    
    # Generate the main query.
    
    # [Changed by Claude under the guidance of Michael McClennen: the status of each
    # active resource is given, from the queue table, as for the others. Each tag is
    # listed once, though the filter by tag adds a row for each tag that matches.]
    
    if ( $active )
    {
	$request->{main_sql} = "
	SELECT $calc edr.*, edq.status, group_concat(distinct tg.tag_id) as tags $extra_fields
	FROM $TABLE{RESOURCE_ACTIVE} as edr
		left join $TABLE{RESOURCE_TAGS} as tg on tg.resource_id = edr.$RESOURCE_IDFIELD
		left join $TABLE{RESOURCE_QUEUE} as edq on edr.$RESOURCE_IDFIELD = edq.eduresource_no
		$join_list
        WHERE $filter_string
	GROUP BY edr.$RESOURCE_IDFIELD $limit";
    }
    
    else
    {
	$request->{main_sql} = "
	SELECT $calc edr.*, act.image as active_image, edi.eduresource_no as has_image,
		wu.real_name as submitted_by $extra_fields
	FROM $TABLE{RESOURCE_QUEUE} as edr
		left join $TABLE{RESOURCE_IMAGES} as edi using (eduresource_no)
		left join $TABLE{RESOURCE_ACTIVE} as act on edr.eduresource_no = act.$RESOURCE_IDFIELD
		left join pbdb_wing.users as wu on wu.id = edr.enterer_id
		$join_list
        WHERE $filter_string
	GROUP BY edr.eduresource_no";
    }
    
    print STDERR "$request->{main_sql}\n\n" if $request->debug;
    
    # Then prepare and execute the main query and the secondary query.
    
    $request->{main_sth} = $dbh->prepare($request->{main_sql});
    $request->{main_sth}->execute();
    
    # If we were asked to get the count, then do so
    
    $request->sql_count_rows;
}


sub generate_join_list {
    
    my ($request, $tables_ref, $active) = @_;
    
    my $joins = '';
    my $idfield = $active ? $RESOURCE_IDFIELD : 'eduresource_no';
    
    if ( $tables_ref->{edi} && $active )
    {
	$joins .= "left join $TABLE{RESOURCE_IMAGES} as edi on edi.eduresource_no = edr.$idfield\n";
    }
    
    if ( $tables_ref->{edt} )
    {
	$joins .= "left join $TABLE{RESOURCE_TAGS} as edt on edt.resource_id = edr.$idfield\n";
    }
    
    return $joins;
}


sub larkin_resources {
    
    my ($request, $dbh) = @_;
    
    $dbh ||= $request->get_connection();
    
    $request->add_output_blocks('main', '1.2:eduresources:larkin');
    
    my $filter_string = "1=1";
    my $limit = "";
    
    $request->{main_sql} = "
    	SELECT edr.*, group_concat(tg.tag_id) as tags
	FROM $TABLE{RESOURCE_ACTIVE} as edr
		left join $TABLE{RESOURCE_TAGS} as tg on tg.resource_id = edr.id
        WHERE $filter_string
	GROUP BY edr.id $limit";
    
    print STDERR "$request->{main_sql}\n\n" if $request->debug;
    
    # Then prepare and execute the main query.
    
    $request->{main_sth} = $dbh->prepare($request->{main_sql});
    $request->{main_sth}->execute();
}


sub list_tags {
    
    my ($request) = @_;
    
    $request->cache_tag_values();
    
    $request->extid_check;
    
    my @result;
    
    foreach my $id ( sort { $a <=> $b } keys %TAG_NAME )
    {
	my $record = { id => $id, name => $TAG_NAME{$id}, resources => $TAG_COUNT{$id} || 0 };
	
	if ( $request->{block_hash}{extids} )
	{
	    $record->{id} = generate_identifier('ETG', $record->{id});
	}
	
	push @result, $record;
    }
    
    $request->list_result(@result);
}


sub cache_tag_values {
    
    my ($request, $dbh) = @_;
    
    # If the contents of this hash have been updated within the past 10 minutes, assume they are good.
    
    return if $TAG_VALUE{_timestamp} && $TAG_VALUE{_timestamp} > (time - 600);
    
    # Otherwise, fill in the hash from the database.
    
    $dbh ||= $request->get_connection;
    
    my $result = $dbh->selectall_arrayref("
	SELECT tag.id, tag.name, count(res.tag_id) as resources
	FROM $TABLE{RESOURCE_TAG_NAMES} as tag LEFT JOIN $TABLE{RESOURCE_TAGS} as res on tag.id = res.tag_id
	GROUP BY tag.id", { Slice => { } });
    
    if ( $result && ref $result eq 'ARRAY' )
    {
	foreach my $r ( @$result )
	{
	    if ( defined $r->{id} && $r->{id} ne '' && $r->{name} )
	    {
		$TAG_VALUE{lc $r->{name}} = $r->{id};
		$TAG_NAME{$r->{id}} = $r->{name};
		$TAG_COUNT{$r->{id}} = $r->{resources};
	    }
	}
	
	$TAG_VALUE{_timestamp} = time;
    }
}


# process_record ( request, record )
# 
# This procedure is called automatically for each record that is expressed via the output block
# '1.2:eduresources:basic'. It cleans up some of the data fields.

sub process_record {
    
    my ($request, $record) = @_;

    # If we have an 'id' field instead of an 'eduresource_no' field, copy the
    # value over.
    
    if ( ! $record->{eduresource_no} && $record->{id} )
    {
	$record->{eduresource_no} = $record->{id};
    }
    
    # If we have a record label hash, fill in those values.
    
    if ( my $label = $request->{my_record_label}{$record->{eduresource_no}} )
    {
	$record->{_label} = $label;
    }
    
    # Generate the proper external identifiers.
    
    if ( $request->{block_hash}{extids} )
    {
	$record->{eduresource_no} = generate_identifier('EDR', $record->{eduresource_no})
	    if $record->{eduresource_no};
    }
    
    # The 'image' filename might be in either of these fields. Append it to the proper path, read
    # from the configuration file. But not for larkin-style requests.
    
    $record->{image} = $record->{active_image} if $record->{active_image};
    
    if ( $record->{image} && $RESOURCE_IMG_PATH )
    {
	$record->{image} = "$RESOURCE_IMG_PATH/$record->{image}";
    }
    
    # If we don't have an image name, just us '1' to indicate that there is an image but it is not
    # stored in a file.
    
    elsif ( $record->{has_image} )
    {
	$record->{image} ||= 1;
    }
    
    # If we have tags, run through the numbers and convert them to names.
    
    if ( my $tag_list = $record->{tags} )
    {
	$request->cache_tag_values();
	
	my @id_list = split(/\s*,\s*/, $tag_list);
	my @tag_names;
	
	foreach my $id (@id_list)
	{
	    push @tag_names, $TAG_NAME{$id} if $TAG_NAME{$id};
	}
	
	$record->{tags} = join(', ', @tag_names);
    }
}


# process_larkin ( request, record )
#
# Process a record if the request format is 'larkin'.

sub process_larkin {

    my ($request, $record) = @_;

    # If we have an eduresource_no field, copy it over.

    if ( ! $record->{id} && $record->{eduresource_no} )
    {
	$record->{id} = $record->{eduresource_no};
    }
    
    # Truncate the created_on field so that it just contains the date.
    
    $record->{created_on} =~ s{\s.*}{} if $record->{created_on};
    
    # The 'image' filename might be in either of these fields.
    
    $record->{image} = $record->{active_image} if $record->{active_image};
    
    # If we have tags, run through the numbers and convert them to names.
    
    if ( my $tag_list = $record->{tags} )
    {
	$request->cache_tag_values();
	
	my @id_list = split(/\s*,\s*/, $tag_list);
	my @tag_names;
	
	foreach my $id (@id_list)
	{
	    push @tag_names, $TAG_NAME{$id} if $TAG_NAME{$id};
	}

	$record->{tags} = \@tag_names;
    }
}


1;
