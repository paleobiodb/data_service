# -*- mode: cperl -*-
# 
# PBDB 1.2
# --------
# 
# The purpose of this file is to test data entry and editing for specimens.
# 

use strict;

use feature 'unicode_strings';
use feature 'fc';

use Test::More tests => 18;

use lib qw(lib ../lib t);

use CoreFunction qw(connectDB configData);
use TableDefs qw(%TABLE original_table_name);
use CoreTableDefs;

use Tester;

# [Changed by Claude under the guidance of Michael McClennen: PBDBTester, a subclass of
# EditTester, provides safe_clear_table and get_session_authinfo.]

use PBDBTester;

# use Data::Dumper::Concise;


# Use the following values from the database in test instances. If these ever become invalid, they
# can be replaced with valid values here.

my $TAXON_1 = 'Dascillidae';
my $TID_1 = '69296';

my $TAXON_2 = 'Dascillus flatus';
my $TID_2 = 'txn:241269';
my $TAXON_NO_2 = '241269';

my $TAXON_3 = 'Dascillidae';
my $TID_3 = 'txn:69296';
my $TAXON_NO_3 = '69296';

# Start by creating an instance of the Tester class, with which to conduct the
# following tests.

my $T = Tester->new({ prefix => 'data1.2' });

# Then check to MAKE SURE that the server is in test mode and the test timescale tables are
# enabled. This is very important, because we DO NOT WANT to change the data in the main
# tables. If we don't get the proper response back, we need to bail out. These count as the first
# two tests in this file.

$T->test_mode('session_data', 'enable') || BAIL_OUT("could not select test session data");

# Finally, grab a database connection and check to make sure that we are actually looking at the
# test tables. That will give us confidence to clear the tables between tests.

my $ET = PBDBTester->new('SpecimenEdit');

# [Changed by Claude under the guidance of Michael McClennen: every table group that
# SpecimenEdit writes to is switched to the test database by select_module_tables, which
# bails out if any of its tables cannot be switched.]

$ET->select_module_tables($T, 'SpecimenEdit');


# The collections copied into the test tables. [Added by Claude under the guidance of
# Michael McClennen]

my (@TEST_COLLS);


# The first testing task it so establish the specimen tables in the test database and select
# them.

subtest 'establish tables' => sub {

    $ET->establish_test_tables('specimen_data', 'test') ||
	BAIL_OUT("could not establish test tables for 'specimen_data'");

    $ET->establish_test_tables('occurrence_data', 'test') ||
	BAIL_OUT("could not establish test tables for 'occurrence_data'");
    
    $ET->fill_test_table('OCCURRENCE_DATA', "taxon_no = $TAXON_NO_2", 'test');
    $ET->fill_test_table('OCCURRENCE_MATRIX', "taxon_no = $TAXON_NO_2", 'test');
    
    # [Added by Claude under the guidance of Michael McClennen: the collection tables are in
    # the test database too, because adding a specimen to a collection updates the
    # collection's occurrence count. Three Permian collections are copied from the real
    # tables, which are only read, along with the collections of the occurrences.]
    
    $ET->establish_test_tables('collection_data', 'test') ||
	BAIL_OUT("could not establish test tables for 'collection_data'");
    
    my $real_matrix = original_table_name($TABLE{COLLECTION_MATRIX});
    
    @TEST_COLLS = $ET->dbh->selectcol_arrayref("
		SELECT collection_no FROM $real_matrix WHERE early_age <= 299 and late_age >= 252
		ORDER BY collection_no LIMIT 3")->@*;
    
    cmp_ok( scalar(@TEST_COLLS), '==', 3, "found three Permian collections" ) ||
	BAIL_OUT("could not find the collections to copy");
    
    # The collections of the occurrences copied above are copied as well, so that the
    # occurrences can be listed.
    
    my $coll_list = join(',', @TEST_COLLS);
    my $coll_expr = "collection_no in ($coll_list) or collection_no in
		(SELECT collection_no FROM $TABLE{OCCURRENCE_DATA})";
    
    $ET->fill_test_table('COLLECTION_DATA', $coll_expr, 'test');
    $ET->fill_test_table('COLLECTION_MATRIX', $coll_expr, 'test');
    
    $ET->start_test_mode('specimen_data') || BAIL_OUT "could not select test specimen tables locally";
    $ET->start_test_mode('occurrence_data') || BAIL_OUT "could not select test occurrence tables locally";
    
    pass('test tables established');
};


# First check that the table schemas for specimens and measurements in the test database match the
# corresponding schemas in the main database.

# subtest 'check schemas' => sub {

#     $ET->check_test_schema('SPECIMEN_DATA');
#     $ET->check_test_schema('MEASUREMENT_DATA');

#     # # Double check to make sure we aren't pointing at the main occurrence table.

#     # my ($count) = $ET->dbh->selectrow_array("SELECT count(*) FROM $TABLE{OCCURRENCE_DATA}");

#     # if ( $count > 1000 )
#     # {
#     # 	BAIL_OUT "test occurrence table contains too many entries - is it the real one?";
#     # }

#     # # If it is okay, then clear the table.
    
#     my ($sql, $result);
    
#     # $sql = "DELETE FROM $TABLE{OCCURRENCE_DATA}";
    
#     # print STDERR "$sql\n\n" if $ET->debug;
    
#     # $result = $ET->dbh->do($sql);
    
#     # $sql = "DELETE FROM $TABLE{OCCURRENCE_MATRIX}";
    
#     # print STDERR "$sql\n\n" if $ET->debug;
    
#     # $result = $ET->dbh->do($sql);
    
#     # Safely clear the occurrence data and matrix tables.

#     $ET->safe_clear_table('OCCURRENCE_DATA', 'enterer_no');
#     $ET->safe_clear_table('OCCURRENCE_MATRIX', 'enterer_no');
    
#     # Copy over some occurrences from the main table to the test table.
    
#     $sql = "REPLACE INTO $TABLE{OCCURRENCE_DATA}
# 		SELECT * FROM $TABLE{'==OCCURRENCE_DATA'} WHERE taxon_no = $TAXON_NO_2";
    
#     print STDERR "$sql\n\n" if $ET->debug;
    
#     $result = $ET->dbh->do($sql);
    
#     diag("Replaced $result items into test occurrence table");
    
#     $sql = "REPLACE INTO $TABLE{OCCURRENCE_MATRIX}
# 		SELECT * FROM $TABLE{'==OCCURRENCE_MATRIX'} WHERE taxon_no = $TAXON_NO_2";
    
#     print STDERR "$sql\n\n" if $ET->debug;
    
#     $result = $ET->dbh->do($sql);
    
#     diag("Replaced $result items into test occurrence matrix");
# };


# Check that we can add records, and that the returned records contain proper identifiers and
# labels. If record addition fails, we bail out of the entire test, because there is no point in
# continuing.

subtest 'add simple' => sub {

    # Safely clear the SPECIMEN_DATA and MEASUREMENT_DATA tables.
    
    $ET->safe_clear_table('MEASUREMENT_DATA', 'enterer_no', 'SPECIMEN_DATA', 'specimen_no');
    $ET->safe_clear_table('SPECIMEN_DATA', 'enterer_no');
    $ET->safe_clear_table('SPECIMEN_MATRIX', 'enterer_no');
    
    # Next, see if a user with ordinary authorizer privileges can add. If this fails, there is no
    # reason to go any further.
    
    $T->set_cookie("session_id", "SESSION-AUTHORIZER");
    
    # [Changed by Claude under the guidance of Michael McClennen: in this file, references to
    # the labels of other records start with '&' instead of '@'.]
    
    my $record1 = [
	       { _label => 'a1',
		 specimen_code => 'TEST SIMPLE 1',
		 # taxon_id => '71894',
		 taxon_name => $TAXON_1,
		 reference_id => 'ref:5041',
		 specimen_side => 'right?',
		 sex => 'male',
		 measurement_source => 'Direct',
		 specelt_id => 'els:500' },
	       { _label => 'm1',
		 specimen_id => '&a1',
		 measurement_type => 'length',
		 max => '1.5 mm',
		 min => '1.2 mm' },
	       { _label => 'm2',
		 specimen_id => '&a1',
		 measurement_type => 'length',
		 max => '1.0 mm',
		 min => '1.0 mm' },
	       ];
    
    my (@r1) = $T->send_records("/specs/addupdate.json?show=crmod,ent", "simple insert 1", json => $record1);
    
    unless ( @r1 )
    {
	BAIL_OUT("adding new records failed");
    }
    
    like( $r1[0]{oid}, qr{^spm:\d+$}, "added specimen record has properly formatted oid" ) &&
	diag("New specimen oid: $r1[0]{oid}");
    is( $r1[0]{rlb}, 'a1', "added specimen record has proper label" );
    
    # print STDERR $T->{last_response}->content;
    
    like( $r1[1]{oid}, qr{^mea:\d+$}, "added measurement record has properly formatted oid" ) &&
    	diag("New measurement oid: $r1[1]{oid}");
    is( $r1[1]{rlb}, "m1", "added measurement record has proper label" );
    
    # Make sure the inserted specimen record has non-zero values in all of the following fields:
    # authorizer_no, enterer_no, created, modified
    
    ok( $r1[0]{ati}, "added specimen record has non-empty authorizer id" );
    ok( $r1[0]{eni}, "added specimen record has non-empty enterer id" );
    ok( $r1[0]{dcr}, "added specimen record has non-empty creation date" ) &&
	cmp_ok( $r1[0]{dcr}, 'gt', "2019-01-01", "added specimen record has non-zero creation date" );
    ok( $r1[0]{dmd}, "added specimen record has non-empty modification date" ) &&
	cmp_ok( $r1[0]{dmd}, 'gt', "2019-01-01", "added specimen record has non-zero modification date" );    
    
    # Check the inserted records against the output of the data retrieval operation.
    
    my ($authorizer_no, $enterer_no) = $ET->get_session_authinfo('SESSION-AUTHORIZER');
    
    my (@check1) = $T->fetch_records("/specs/list.json?all_records&specs_entered_by=$enterer_no&show=crmod,ent",
				     "fetch entered specimens");
    
    # Delete the label from the record returned by the insertion operation, and also the record
    # type if any. Currently, this field appears unnecessarily in the returned measurement
    # records. Tthen compare the retrieved record to that, to make sure that the insertion
    # operation return matches the data retrieval return.
    
    foreach my $r (@r1)
    {
	delete $r->{rlb};
	delete $r->{typ};
    }
    
    cmp_ok(@check1, '==', 1, "retrieved single inserted specimen record") &&
	is_deeply($check1[0], $r1[0], "retrieved record matches result of insertion");
    
    my (@check2) = $T->fetch_records("/specs/measurements.json?spec_id=$check1[0]{oid}",
				     "fetch entered measurements");
    
    if ( cmp_ok(@check2, '==', 2, "retrieved two inserted measurement records") )
    {
	is_deeply($check2[0], $r1[1], "first retrieved measurement matches result of insertion");
	is_deeply($check2[1], $r1[2], "second retrieved measurement matches result of insertion");
    }
    
    # Now try adding a specimen tied to an existing occurrence.
    
    my ($occ1) = $T->fetch_records("/occs/list.json?taxon_name=$TAXON_2&limit=1", "fetched an occurrence");
    
    my $occ_id = $occ1->{oid};
    
    diag("Fetched occurrence oid: $occ_id");
    
    my $record2 = { _label => 'a2',
		    specimen_code => 'TEST SIMPLE 2',
		    occurrence_id => $occ_id,
		    reference_id => 'ref:5041',
		    specimen_side => 'left',
		    sex => 'male',
		    measurement_source => 'Direct',
		    specelt_id => 'els:500' };
    
    my (@r1) = $T->send_records("/specs/addupdate.json", "simple insert 2", json => $record2);
    
    if ( @r1 )
    {
	is( $r1[0]{qid}, $occ_id, "added specimen has proper occurrence id" );
	is( $r1[0]{tna}, $TAXON_2, "added specimen has proper taxon name" );
    }

};


# Check the various formats allowed for the request body. The first format, an array of object
# records, was already checked above.

subtest 'request body' => sub {
    
    $T->set_cookie("session_id", "SESSION-ENTERER");
    
    # Safely clear the SPECIMEN_DATA and MEASUREMENT_DATA tables.
    
    $ET->safe_clear_table('MEASUREMENT_DATA', 'enterer_no', 'SPECIMEN_DATA', 'specimen_no');
    $ET->safe_clear_table('SPECIMEN_DATA', 'enterer_no');
    $ET->safe_clear_table('SPECIMEN_MATRIX', 'enterer_no');
    
    # Try a single object record.
    
    my $format2 = { _label => 'a1',
		    specimen_code => 'TEST FORMAT 2',
		    taxon_name => $TAXON_1,
		    reference_id => 'ref:5041',
		    specimen_side => 'right?',
		    sex => 'male',
		    measurement_source => 'Direct',
		    specelt_id => 'els:500' };
    
    my (@r2) = $T->send_records("/specs/addupdate.json", "superuser add 2", json => $format2);
    
    cmp_ok( @r2, '==', 1, "inserted one record with single record request body" ) &&
	is( $r2[0]{smi}, 'TEST FORMAT 2' );

    # Now try a list of object records with some common parameters.
    
    my $format3 = { all => { taxon_name => $TAXON_1,
			     reference_id => 'ref:5041' },
		    records => [{ _label => 'a2',
				  specimen_code => 'TEST FORMAT 3a',
				  specimen_side => 'right?',
				  sex => 'male',
				  measurement_source => 'Direct',
				  specelt_id => 'els:500' },
			        { _label => 'a3',
				  specimen_code => 'TEST FORMAT 3b',
				  specimen_side => 'left',
				  sex => 'male',
				  measurement_source => 'Direct',
				  specelt_id => 'els:500' }],
		  };
    
    my (@r3) = $T->send_records("/specs/addupdate.json", "superuser add 3", json => $format3);
    
    if ( cmp_ok( @r3, '==', 2, "inserted two records as a JSON array" ) )
    {
	is( $r3[0]{smi}, 'TEST FORMAT 3a', "record had proper specimen code" );
	is( $r3[0]{tna}, $TAXON_1, "record had proper taxonomic name" );
	is( $r3[0]{rid}, 'ref:5041', "record had proper reference id");
	is( $r3[1]{smi}, 'TEST FORMAT 3b', "record had proper specimen code" );
	is( $r3[1]{tna}, $TAXON_1, "record had proper taxonomic name");
	is( $r3[1]{rid}, 'ref:5041', "record had proper reference id");
    }
    
    # Now try a list of form fields to be URL encoded. This will simulate an insertion from a web
    # form.

    my $format4 = [ _label => 'a2',
    		    specimen_code => 'TEST FORMAT 4',
    		    taxon_name => $TAXON_1,
    		    reference_id => 'ref:5041',
    		    specimen_side => 'right?',
    		    sex => 'male',
    		    measurement_source => 'Direct',
    		    specelt_id => 'els:500' ];
    
    my (@r4) = $T->send_records("/specs/addupdate.json", "superuser add 4", form => $format4);
    
    cmp_ok( @r4, '==', 1, "inserted one record with form body" ) &&
    	is( $r4[0]{smi}, 'TEST FORMAT 4', "record had proper specimen code" );

    # Now verify that the proper number of records were actually inserted.

    $ET->ok_record_count(4, 'SPECIMEN_DATA', '*', "three specimen records were inserted");
};


# Test that we can insert and delete records, 

subtest 'insert and delete' => sub {

    # Get a count of the number of specimens and measurements first.

    my $spec_count = $ET->count_records('SPECIMEN_DATA');
    my $matr_count = $ET->count_records('SPECIMEN_MATRIX');
    my $meas_count = $ET->count_records('MEASUREMENT_DATA');
    
    is($spec_count, $matr_count, "specimen count and matrix count are the same");
    
    # Then see if a user with the admin privileges can add. If this fails, there is no
    # reason to go any further.
    
    $T->set_cookie("session_id", "SESSION-AUTHORIZER");
    
    my $input = [
		 { _label => 'a1',
		   specimen_code => 'TEST.a1',
		   taxon_name => $TAXON_1,
		   reference_id => 'ref:5041',
		   specimen_side => 'right?',
		   sex => 'male',
		   measurement_source => 'Direct',
		   specelt_id => 'els:500' },
		 { _label => 'm1',
		   specimen_id => '&a1',
		   measurement_type => 'length',
		   max => '2.5 mm',
		   min => '2.2 mm' },
		 { _label => 'a2',
		   specimen_code => 'TEST.a2',
		   taxon_name => $TAXON_1,
		   reference_id => 'ref:5041',
		   specimen_side => 'right?',
		   sex => 'male',
		   measurement_source => 'Direct',
		   specelt_id => 'els:500' },
		 { _label => 'm2',
		   specimen_id => '&a1',
		   measurement_type => 'length',
		   max => '3.5 mm',
		   min => '3.2 mm' },
		 { _label => 'm3',
		   specimen_id => '&a1',
		   measurement_type => 'length',
		   max => '4.5 mm',
		   min => '4.2 mm' }
		];
    
    my (@r1) = $T->send_records("/specs/addupdate.json", "add records", json => $input);
    
    unless ( @r1 )
    {
	BAIL_OUT("adding new records failed");
    }
    
    my (@spec, @meas);
    
    foreach my $r ( @r1 )
    {
	if ( $r->{oid} && $r->{oid} =~ /^spm/ )
	{
	    push @spec, $r->{oid};
	}

	elsif ( $r->{oid} && $r->{oid} =~ /^mea/ )
	{
	    push @meas, $r->{oid};
	}

	else
	{
	    diag "bad oid: '$r->{oid}'";
	}
    }
    
    my $new_spec_count = $ET->count_records('SPECIMEN_DATA');
    my $new_matr_count = $ET->count_records('SPECIMEN_MATRIX');
    my $new_meas_count = $ET->count_records('MEASUREMENT_DATA');
    
    is($new_spec_count, $spec_count+2, "specimen count added two records");
    is($new_meas_count, $meas_count+3, "measurement count added three records");
    is($new_spec_count, $new_matr_count, "specimen count and matrix count are the same");

    # Check that we inserted the correct number of records. If not, then there is no point in
    # continuing with the test.
    
    cmp_ok( @meas, '==', 3, "inserted three measurement records" );
    cmp_ok( @spec, '==', 2, "inserted two specimen records" ) || return;
	
    # Check that the specimen matrix was properly updated to match the inserted records.
    
    # [Changed by Claude under the guidance of Michael McClennen: fetch_records, with the
    # specimen numbers from the identifiers.]
    
    my $spec_list = join(',', map { /(\d+)$/ ? $1 : () } @spec);
    my (@matr) = $ET->fetch_records('SPECIMEN_MATRIX', "specimen_no in ($spec_list)");
    
    cmp_ok( @matr, '==', @spec, "matrix records found for each inserted specimen record" );

    # $$$ we need to check the individual fields
    
    # Now try deleting the inserted records.
    
    my $spec_ids = join(',', @spec);
    
    my (@m1) = $T->fetch_records("/specs/measurements.json?spec_id=$spec_ids", "fetch measurements");
    
    cmp_ok(@m1, '==', 3, "fetched three inserted measurements");
    
    my (@d1) = $T->fetch_records("/specs/delete.json?specimen_id=$spec[0]", "delete record with url param");
    
    # print STDERR Dumper(@d1);
    
    ok( @d1, "deleted a record with url param") &&
	is( $d1[0]{oid}, $spec[0], "deleted proper record with url param" );
    
    my (@d2) = $T->send_records("/specs/delete.json", "delete record with body",
				json => { specimen_id => $spec[1] });
    
    ok( @d2, "deleted a record with body") &&
	is( $d2[0]{oid}, $spec[1], "deleted proper record with body" );
    
    my (@m2) = $T->fetch_records("/specs/measurements.json?spec_id=$spec_ids",
				 "fetch measurements", { no_records_ok => 1 });
    
    cmp_ok(@m2, '==', 0, "all three measurements were deleted along with specimens");
    
    $ET->ok_record_count($spec_count, 'SPECIMEN_DATA', '*', "insert and delete left same number of specimens");
    $ET->ok_record_count($matr_count, 'SPECIMEN_MATRIX', '*', "insert and delete left same number of matrix rows");
    $ET->ok_record_count($meas_count, 'MEASUREMENT_DATA', '*', "insert and delete left same number of measurements");
    
};
    

# Now insert some more records, and then test that we can update them in place.

subtest 'update' => sub {

    $T->set_cookie("session_id", "SESSION-AUTHORIZER");
    
    my $input = [
		 { _label => 'a1',
		   specimen_code => 'TEST.b1',
		   taxon_name => $TAXON_1,
		   reference_id => 'ref:5041',
		   specimen_side => 'right?',
		   sex => 'male',
		   measurement_source => 'Direct',
		   specelt_id => 'els:500' },
		 { _label => 'm1',
		   specimen_id => '&a1',
		   measurement_type => 'length',
		   max => '2.5 mm',
		   min => '2.2 mm' },
		 { _label => 'a2',
		   specimen_code => 'TEST.b2',
		   taxon_name => $TAXON_1,
		   reference_id => 'ref:5041',
		   specimen_side => 'right?',
		   sex => 'male',
		   measurement_source => 'Direct',
		   specelt_id => 'els:500' },
		 { _label => 'm2',
		   specimen_id => '&a1',
		   measurement_type => 'length',
		   max => '3.5 mm',
		   min => '3.2 mm' },
		 { _label => 'm3',
		   specimen_id => '&a1',
		   measurement_type => 'length',
		   max => '4.5 mm',
		   min => '4.2 mm' }
		];
    
    my (@r1) = $T->send_records("/specs/addupdate.json", "add records", json => $input);
    
    cmp_ok(@r1, '==', 5, "inserted five records") || return;
    
    # print STDERR Dumper(@r1);

    my (@spec, @meas);
    
    foreach my $r (@r1)
    {
	push @spec, $r->{oid} if $r->{oid} =~ /^spm/;
	push @meas, $r->{oid} if $r->{oid} =~ /^mea/;
    }
    
    my $update = [{ _label => 'a2',
		    specimen_id => $spec[1],
		    sex => 'female' },
	          { _label => 'm2',
		    measurement_id => $meas[1],
		    measurement_type => 'width' },
	          { _label => 'm3',
		    measurement_id => $meas[2],
		    measurement_type => 'width' }];
    
    my (@r2) = $T->send_records("/specs/addupdate.json", "update records", json => $update);
    
    cmp_ok(@r2, '==', 3, "updated three records") || return;

    is( $r2[0]{smx}, 'female', "specimen record was updated" );
    is( $r2[0]{rid}, 'ref:5041', "unupdated fields were preserved" );
    is( $r2[1]{mty}, 'width', "measurement record 1 was updated" );
    is( $r2[1]{mvu}, '3.5 mm', "measurement record 1 was properly updated" );
    is( $r2[2]{mty}, 'width', "measurement record 2 was updated" );
    is( $r2[2]{mvl}, '4.2 mm', "unupdated fields were preserved" );
};


# Check that insertion and deletion of specimens in a known collection properly creates and
# removes occurrence records.

subtest 'insert and delete from collection' => sub {
    
    # First fetch a collection.
    
    # [Changed by Claude under the guidance of Michael McClennen: the collection is one of
    # those copied into the test tables.]
    
    my ($coll1) = { oid => "col:$TEST_COLLS[0]" };
    
    my $coll_id = $coll1->{oid};

    # diag("SKIPPING") && return;
    
    diag("Fetched collection oid: $coll_id");
    
    # Then add an specimen record linked to that collection.
    
    my $record = { _label => 'a2',
		    specimen_code => 'TEST COLL 1',
		    taxon_id => $TID_2,
		    collection_id => $coll_id,
		    reference_id => 'ref:5041',
		    specimen_side => 'left',
		    sex => 'male',
		    measurement_source => 'Direct',
		    specelt_id => 'els:500' };
    
    my (@r1) = $T->send_records("/specs/addupdate.json", "test coll 1", json => $record);
    
    # We can abort this subtest if the addition does not succeed.
    
    return unless @r1;
    
    is( $r1[0]{cid}, $coll_id, "added specimen has proper collection id" );
    is( $r1[0]{tid}, $TID_2, "added specimen has proper taxon id" );

    # Now check that an occurrence was created for this specimen. Abort the subtest if not.
    
    my $occ_id = $r1[0]{qid};
    
    ok($occ_id, "added specimen has an occurrence id") || return;
    
    my (@f2) = $T->fetch_records("/occs/single.json?occ_id=$occ_id&show=abund");

    is( $f2[0]{oid}, $occ_id, "fetched record has proper occurrence id" );
    is( $f2[0]{abv}, '1', "fetched occurrence has an abundance of 1" );
    
    # Now add a second specimen record with the same taxon id.
    
    $record = { _label => 'a2',
		specimen_code => 'TEST COLL 2',
		taxon_id => $TID_2,
		collection_id => $coll_id,
		reference_id => 'ref:5041',
		specimen_side => 'left',
		sex => 'male',
		measurement_source => 'Direct',
		specelt_id => 'els:500' };
    
    my (@r2) = $T->send_records("/specs/addupdate.json", "test coll 2", json => $record);

    is( $r2[0]{qid}, $occ_id, "second added specimen had the same occurrence id" );
    
    my (@f2) = $T->fetch_records("/occs/single.json?occ_id=$occ_id&show=abund");
    
    is( $f2[0]{abv}, '2', "fetched occurrence now has an abundance of 2" );

    # Now add a third specimen record with a different taxon id.
    
    $record = { _label => 'a2',
		specimen_code => 'TEST COLL 3',
		taxon_id => $TID_3,
		collection_id => $coll_id,
		reference_id => 'ref:5041',
		specimen_side => 'left',
		sex => 'male',
		measurement_source => 'Direct',
		specelt_id => 'els:500' };

    my (@r3) = $T->send_records("/specs/addupdate.json", "test coll 3", json => $record);
    
    my $occ_2 = $r3[0]{qid};
    
    ok( $occ_2, "third added specimen had a non-empty occurrence id" ) || return;
    
    isnt( $occ_2, $occ_id, "third added specimen had a different occurrence id than the first two" );
    
    # Now we delete the third specimen, and check that its occurrence is deleted as well.

    my (@d3) = $T->fetch_records("/specs/delete.json?spec_id=$r3[0]{oid}");

    my $x1 = $T->fetch_nocheck("/occs/list.json?occ_id=$occ_2");

    $T->ok_no_records($x1, "second added occurrence is now gone");
    
    my (@f3) = $T->fetch_nocheck("/occs/list.json?occ_id=$occ_id", "first added occurrence is still there");
    
    # Now we delete the second specimen, and check that its occurrence remains with an abundance
    # count reduced to 1.

    my (@d2) = $T->fetch_records("/specs/delete.json?spec_id=$r2[0]{oid}");

    my (@f4) = $T->fetch_records("/occs/list.json?occ_id=$occ_id&show=abund");
    
    is( $f4[0]{abv}, '1', "fetched occurrence now has an abundance of 1" );

    # Then we delete the first specimen, and check that its occurrence has now vanished.

    my (@d1) = $T->fetch_records("/specs/delete.json?spec_id=$r1[0]{oid}");

    my $x2 = $T->fetch_nocheck("/occs/list.json?occ_id=$occ_id");

    $T->ok_no_records($x2, "first added occurrence is now gone");
};


# Check that insertions and updates with bad values are caught and properly reported.

subtest 'bad values' => sub {
    
    $T->set_cookie("session_id", "SESSION-ENTERER");
    
    # Send a record with nothing in it at all.
    
    my $bad_insert = { _label => 'a1' };
    
    $T->send_records("/specs/addupdate.json", "add records", json => $bad_insert,
		     { no_check => 1 });
    
    $T->ok_error_like(qr/E_BAD_RECORD/, "got 'E_BAD_RECORD' with nearly empty record");
    $T->cmp_ok_errors('==', 1, "got one error");
    
    # An item in a list that is not an object gets E_BAD_RECORD and a 400 response, and
    # an empty object is skipped rather than processed as a record. [Added by Claude under
    # the guidance of Michael McClennen]
    
    $T->send_records("/specs/addupdate.json", "add records",
		     json => [ { _label => 'a1' }, 'not a record' ], { no_check => 1 });
    
    $T->ok_response_code('400', "an item that is not an object gets a 400 response");
    $T->ok_error_like(qr/E_BAD_RECORD.*cannot be decoded/, "got 'E_BAD_RECORD' for it");
    
    $T->send_records("/specs/addupdate.json", "add records", json => [ { } ],
		     { no_check => 1 });
    
    $T->ok_response_code('200', "a list with only an empty object gets a 200 response");
    $T->cmp_ok_errors('==', 0, "the empty object was not processed as a record");
    
    # Now send one that is clearly a specimen but has missing fields.
    
    $bad_insert = { _label => 'a1',
		    taxon_name => 'Stegosaurus' };
    
    $T->send_records("/specs/addupdate.json", "add records", json => $bad_insert,
		     { no_check => 1 });

    $T->ok_error_like(qr/E_REQUIRED.*a1.*reference_id/, "got missing reference_id");
    $T->ok_error_like(qr/E_REQUIRED.*specimen_code/, "got missing specimen_code");
    $T->cmp_ok_errors('==', 2, "got 2 errors");
    
    # Now send one that has all required fields but a bad collection_id.
    
    $bad_insert = { _label => 'a1',
		    specimen_code => 'BAD 1',
		    reference_id => 'ref:5041',
		    collection_id => 'col:99999999',
		    taxon_name => 'Stegosaurus' };
    
    $T->send_records("/specs/addupdate.json", "add records", json => $bad_insert,
		     { no_check => 1 });
    $T->ok_error_like(qr/E_KEY_NOT_FOUND.*collection_id/, "got bad collection_id");
    $T->cmp_ok_errors('==', 1, "got one error");

    # Now send one that has all required fields but a bad occurrence_id.

    $bad_insert = { _label => 'a1',
		    specimen_code => 'BAD 1',
		    reference_id => 'ref:5041',
		    occurrence_id => 'occ:99999999' };
    
    $T->send_records("/specs/addupdate.json", "add records", json => $bad_insert,
		     { no_check => 1 });
    $T->ok_error_like(qr/E_KEY_NOT_FOUND.*occurrence_id/, "got bad occurrence_id");
    $T->cmp_ok_errors('==', 1, "got one error");
    
    # Now send one with both collection_id and occurrence_id
    
    $bad_insert = { _label => 'a1',
		    specimen_code => 'BAD 1',
		    reference_id => 'ref:5041',
		    occurrence_id => 'occ:123',
		    collection_id => 'col:123' };
    
    $T->send_records("/specs/addupdate.json", "add records", json => $bad_insert,
		     { no_check => 1 });
    $T->ok_error_like(qr/E_PARAM.*collection_id.*occurrence_id/, "flagged parameter conflict");

    # And one with both taxon_name and taxon_id

    $bad_insert = { _label => 'a1',
		    specimen_code => 'BAD 1',
		    reference_id => 'ref:5041',
		    taxon_id => 'txn:69296',
		    taxon_name => 'Stegosaurus' };
    
    $T->send_records("/specs/addupdate.json", "add records", json => $bad_insert,
		     { no_check => 1 });
    $T->ok_error_like(qr/E_PARAM.*taxon_name.*taxon_id/, "flagged parameter conflict");
    
    # Now send some records with improper external identifiers.
    
    $bad_insert = { _label => 'a1',
		    specimen_code => 'BAD 1',
		    reference_id => 'col:5041',
		    taxon_name => 'Stegosaurus' };
    
    $T->send_records("/specs/addupdate.json", "add records", json => $bad_insert,
		     { no_check => 1 });
    $T->ok_error_like(qr/(E_FORMAT|E_PARAM|E_EXTTYPE|E_EXTID).*reference_id/, "flagged bad exttype");
    
    $bad_insert = { _label => 'a1',
		    specimen_code => 'BAD 1',
		    collection_id => 'occ:123',
		    taxon_name => 'Stegosaurus' };
    
    $T->send_records("/specs/addupdate.json", "add records", json => $bad_insert,
		     { no_check => 1 });
    $T->ok_error_like(qr/(E_FORMAT|E_PARAM|E_EXTTYPE|E_EXTID).*collection_id/, "flagged bad exttype");
    
    $bad_insert = { _label => 'a1',
		    specimen_code => 'BAD 1',
		    occurrence_id => 'col:123',
		    taxon_name => 'Stegosaurus' };
    
    $T->send_records("/specs/addupdate.json", "add records", json => $bad_insert,
		     { no_check => 1 });
    $T->ok_error_like(qr/(E_FORMAT|E_PARAM|E_EXTTYPE|E_EXTID).*occurrence_id/, "flagged bad exttype");
    
    $bad_insert = { _label => 'a1',
		    specimen_code => 'BAD 1',
		    specelt_id => 'occ:123',
		    taxon_name => 'Stegosaurus' };
    
    $T->send_records("/specs/addupdate.json", "add records", json => $bad_insert,
		     { no_check => 1 });
    $T->ok_error_like(qr/(E_FORMAT|E_PARAM|E_EXTTYPE|E_EXTID).*specelt_id/, "flagged bad exttype");

    # Now the same with misformatted values.
    
    $bad_insert = { _label => 'a1',
		    specimen_code => 'BAD 1',
		    reference_id => 'abcd',
		    taxon_name => 'Stegosaurus' };
    
    $T->send_records("/specs/addupdate.json", "add records", json => $bad_insert,
		     { no_check => 1 });
    $T->ok_error_like(qr/(E_FORMAT|E_PARAM|E_EXTTYPE|E_EXTID).*reference_id/, "flagged misformatted value");
    
    $bad_insert = { _label => 'a1',
		    specimen_code => 'BAD 1',
		    collection_id => 'abcd',
		    taxon_name => 'Stegosaurus' };
    
    $T->send_records("/specs/addupdate.json", "add records", json => $bad_insert,
		     { no_check => 1 });
    $T->ok_error_like(qr/(E_FORMAT|E_PARAM|E_EXTTYPE|E_EXTID).*collection_id/, "flagged misformatted value");
    
    $bad_insert = { _label => 'a1',
		    specimen_code => 'BAD 1',
		    occurrence_id => 'abcd',
		    taxon_name => 'Stegosaurus' };
    
    $T->send_records("/specs/addupdate.json", "add records", json => $bad_insert,
		     { no_check => 1 });
    $T->ok_error_like(qr/(E_FORMAT|E_PARAM|E_EXTTYPE|E_EXTID).*occurrence_id/, "flagged misformatted value");
    
    $bad_insert = { _label => 'a1',
		    specimen_code => 'BAD 1',
		    specelt_id => 'abcd',
		    taxon_name => 'Stegosaurus' };
    
    $T->send_records("/specs/addupdate.json", "add records", json => $bad_insert,
		     { no_check => 1 });
    $T->ok_error_like(qr/(E_FORMAT|E_PARAM|E_EXTTYPE|E_EXTID).*specelt_id/, "flagged misformatted value");

    # Now try bad values for the non-identifier parameters.

    # $bad_insert = { _label => 'a1',
    # 		    specimen_code => 'BAD 1',
    # 		    taxon_name => 'Bad!!!' };

    # $T->send_records("/specs/addupdate.json", "add records", json => $bad_insert,
    # 		     { no_check => 1 });
    # $T->ok_error_like(qr/(E_FORMAT|E_PARAM|E_EXTTYPE|E_EXTID).*taxon_name/, "flagged misformatted value");
    
    
};


# Check that changing a collection id or occurrence id is not allowed.

subtest 'change occurrence' => sub {

    # First fetch a collection.
    
    # [Changed by Claude under the guidance of Michael McClennen: the collections are two of
    # those copied into the test tables.]
    
    my ($coll2, $coll1) = map { { oid => "col:$_" } } @TEST_COLLS[1,2];
    
    my $coll_id = $coll1->{oid};
    
    diag("Fetched collection oid: $coll_id");
    
    # Then add an specimen record linked to that collection.
    
    my $record = { _label => 'a2',
		    specimen_code => 'TEST UPDATE CHECK 1',
		    taxon_id => $TID_2,
		    collection_id => $coll_id,
		    reference_id => 'ref:5041',
		    specimen_side => 'left',
		    sex => 'male',
		    measurement_source => 'Direct',
		    specelt_id => 'els:500' };
    
    my (@r1) = $T->send_records("/specs/addupdate.json", "test update 1", json => $record);
    
    # We can abort this subtest if the addition does not succeed.
    
    return unless @r1;
    
    is( $r1[0]{cid}, $coll_id, "added specimen has proper collection id" );
    is( $r1[0]{tid}, $TID_2, "added specimen has proper taxon id" );
    
    # Now check that we can update the record by presenting the same fields a second time.

    $record->{specimen_id} = $r1[0]{oid};
    $record->{occurrence_id} = $r1[0]{qid};
    
    my (@r2) = $T->send_records("/specs/update.json", "test update 2", json => $record);
    
    # $T->test_mode('debug', 'enable');
    
    # But check that changing the collection_id is rejected.
    
    my $record2 = { %$record, collection_id => $coll2->{oid} };
    
    my ($m3) = $T->send_records("/specs/update.json", "test update 3", json => $record2, { no_check => 1 });
    
    $T->ok_error_like(qr/E_CANNOT_CHANGE/, "got 'E_CANNOT_CHANGE' when attempting to update collection_id");
    
    # Check that changing the occurrence_id is also rejected.

    my $record3 = { %$record, occurrence_id => 'occ:12345' };

    my ($m4) = $T->send_records("/specs/update.json", "test update 4", json => $record3, { no_check => 1 });
    
    $T->ok_error_like(qr/E_CANNOT_CHANGE/, "got 'E_CANNOT_CHANGE' when attempting to update occurrence_id");
    
    # $T->test_mode('debug', 'disable');
};


# Check that other errors are reported properly.

# [Changed by Claude under the guidance of Michael McClennen: this subtest was a placeholder.]

subtest 'other errors' => sub {
    
    $T->set_cookie("session_id", "SESSION-AUTHORIZER");
    
    # A record sent to specs/update without a specimen identifier would be a new record,
    # which this operation does not create.
    
    my ($m1) = $T->send_data_nocheck("/specs/update.json", "update with no id",
				     json => [ { _label => 'u1', specimen_code => 'NO ID',
						 taxon_id => $TID_2, reference_id => 'ref:5041' } ]);
    
    isnt( $T->get_response_code($m1), '200', "update with no id did not succeed" );
    
    $ET->ok_record_count(0, 'SPECIMEN_DATA', "specimen_id = 'NO ID'", "nothing was stored");
    
    # A specimen identifier that is not of the right form is rejected.
    
    my ($m2) = $T->send_data_nocheck("/specs/update.json", "update with a bad id",
				     json => [ { specimen_id => 'abc', specimen_code => 'BAD ID' } ]);
    
    $T->ok_response_code($m2, '400', "update with a bad id gets 400");
    $T->ok_error_like($m2, qr{specimen_id}, "the error names 'specimen_id'");
    
    # So is one of the wrong type.
    
    my ($m3) = $T->send_data_nocheck("/specs/update.json", "update with an id of the wrong type",
				     json => [ { specimen_id => 'occ:1', specimen_code => 'BAD ID' } ]);
    
    $T->ok_response_code($m3, '400', "update with an id of the wrong type gets 400");
    $T->ok_error_like($m3, qr{E_EXTID .*specimen_id}, "and E_EXTID");
};
    

subtest 'unknown taxon' => sub {

    pass('placeholder');
    
    my $record2 = { _label => 'a1',
    		    specimen_code => 'TEST.2',
    		    # [Changed by Claude under the guidance of Michael McClennen: the subgenus is
    		    # capitalized. 'Foo (baff) bazz' is rejected by the name parser.]
    		    taxon_name => 'Foo (Baff) bazz',
    		    reference_id => 'ref:5041',
    		    collection_id => "col:$TEST_COLLS[0]"
    		  };
    
    my (@r2) = $T->send_records("/specs/addupdate.json?allow=UNKNOWN_TAXON", "add with unknown taxon",
				json => $record2);

    if ( @r2 )
    {
	like($r2[0]{oid}, qr{^spm:\d+$}, "added record has properly formatted oid") &&
	    diag("New specimen oid: $r2[0]{oid}");
	
	is( $r2[0]{idn}, "Foo (Baff) bazz", "added record has proper identified name" );
	is( $r2[0]{cid}, "col:$TEST_COLLS[0]", "added record has the proper collection id" );
    }
};


# [Added by Claude under the guidance of Michael McClennen: the following four subtests.]

# Return the number from an identifier such as 'spm:12'.

sub id_no {
    
    my ($oid) = @_;
    
    return $oid && $oid =~ /(\d+)$/ ? $1 : 0;
}


# The operation specs/addupdate_measurements adds and updates measurements of existing
# specimens. The parameter 'return' selects the updated measurements, all measurements of
# each specimen with an updated one, or nothing. The numeric part of each value is stored in
# the corresponding 'real_' column.

subtest 'measurements endpoint' => sub {
    
    $T->set_cookie("session_id", "SESSION-AUTHORIZER");
    
    my ($spec) = $T->send_records("/specs/addupdate.json", "add a specimen to measure",
				  json => [ { _label => 's1', specimen_code => 'TEST MEAS 1',
					      taxon_id => $TID_2, reference_id => 'ref:5041' } ]);
    
    my $spec_id = $spec && $spec->{oid} || return;
    
    my (@r1) = $T->send_records("/specs/addupdate_measurements.json?return=updated",
				"add a measurement",
				json => [ { _label => 'w1', specimen_id => $spec_id,
					    measurement_type => 'width', average => '2.5 mm',
					    min => '.5', max => '12.75 mm' } ]);
    
    cmp_ok( scalar(@r1), '==', 1, "one measurement was returned" ) || return;
    
    is( $r1[0]{sid}, $spec_id, "it belongs to the specimen" );
    is( $r1[0]{mva}, '2.5 mm', "it has the average as given" );
    is( $r1[0]{rlb}, 'w1', "it has its label" );
    
    my $meas_no = id_no($r1[0]{oid});
    
    my ($m) = $ET->fetch_records('MEASUREMENT_DATA', "measurement_no = $meas_no");
    
    is( $m && $m->{real_average} + 0, 2.5, "real_average is the number from the average" );
    is( $m && $m->{real_min} + 0, 0.5, "real_min is the number from '.5'" );
    is( $m && $m->{real_max} + 0, 12.75, "real_max is the number from the max" );
    
    # A second measurement with return=specimen brings back both measurements.
    
    my (@r2) = $T->send_records("/specs/addupdate_measurements.json?return=specimen",
				"add a second measurement",
				json => [ { specimen_id => $spec_id, measurement_type => 'length',
					    average => '4 mm' } ]);
    
    cmp_ok( scalar(@r2), '==', 2, "both measurements of the specimen were returned" );
    
    # An update by measurement_id changes only that measurement.
    
    my (@r3) = $T->send_records("/specs/addupdate_measurements.json?return=updated",
				"update a measurement",
				json => [ { measurement_id => $r1[0]{oid}, average => '3.0 mm' } ]);
    
    is( $r3[0] && $r3[0]{mva}, '3.0 mm', "the measurement was updated" );
    is( $r3[0] && $r3[0]{mvu}, '12.75 mm', "and its other values were kept" );
    
    ($m) = $ET->fetch_records('MEASUREMENT_DATA', "measurement_no = $meas_no");
    
    is( $m && $m->{real_average} + 0, 3, "real_average was updated" );
    
    # Without 'return', only the updated measurements are returned.
    
    my (@r5) = $T->send_records("/specs/addupdate_measurements.json", "add with the default return",
				json => [ { specimen_id => $spec_id, measurement_type => 'length',
					    average => '6 mm' } ]);
    
    cmp_ok( scalar(@r5), '==', 1, "by default only the new measurement was returned" );
    
    # With return=none, nothing is returned.
    
    my ($m4) = $T->send_data("/specs/addupdate_measurements.json?return=none",
			     "add a measurement and return nothing",
			     json => [ { specimen_id => $spec_id, measurement_type => 'height',
					 average => '1 mm' } ]);
    
    $T->ok_response_code($m4, '200', "the request succeeded");
    $T->ok_no_records($m4, "and nothing was returned");
    
    $ET->ok_record_count(4, 'MEASUREMENT_DATA', "specimen_no = " . id_no($spec_id),
			 "the specimen has four measurements");
};


# A measurement with no specimen identifier, following a specimen in the same request,
# belongs to that specimen.

subtest 'measurement follows specimen' => sub {
    
    $T->set_cookie("session_id", "SESSION-AUTHORIZER");
    
    my (@r) = $T->send_records("/specs/addupdate.json", "add a specimen and a measurement",
			       json => [ { _label => 's2', specimen_code => 'TEST FOLLOW 1',
					   taxon_id => $TID_2, reference_id => 'ref:5041' },
					 { _label => 'f1', measurement_type => 'length',
					   max => '4 mm' } ]);
    
    my ($spec) = grep { $_->{oid} && $_->{oid} =~ /^spm/ } @r;
    my ($meas) = grep { $_->{oid} && $_->{oid} =~ /^mea/ } @r;
    
    ok( $spec && $meas, "a specimen and a measurement were added" ) || return;
    
    is( $meas->{sid}, $spec->{oid}, "the measurement belongs to the specimen" );
};


# Only the owner of a specimen may delete it, and nobody may without logging in. Several
# specimens may be deleted at once, and deleting one that does not exist is an error.

subtest 'delete permissions and lists' => sub {
    
    $T->set_cookie("session_id", "SESSION-AUTHORIZER");
    
    my (@r) = $T->send_records("/specs/addupdate.json", "add two specimens",
			       json => [ map { { _label => "d$_", specimen_code => "TEST DEL $_",
						 taxon_id => $TID_2, reference_id => 'ref:5041' } }
					 1..2 ]);
    
    cmp_ok( scalar(@r), '==', 2, "two specimens were added" ) || return;
    
    my $list = join(',', map { $_->{oid} } @r);
    my $nos = join(',', map { id_no($_->{oid}) } @r);
    
    $T->set_cookie("session_id", "SESSION-OTHER");
    
    my ($m1) = $T->fetch_nocheck("/specs/delete.json?specimen_id=$r[0]{oid}",
				 "delete by somebody else");
    
    $T->ok_response_code($m1, '400', "a delete by somebody else gets 400");
    $T->ok_error_like($m1, qr{E_PERM}, "and E_PERMISSION");
    
    $T->set_cookie("session_id", "");
    
    my ($m2) = $T->fetch_nocheck("/specs/delete.json?specimen_id=$r[0]{oid}",
				 "delete without logging in");
    
    $T->ok_response_code($m2, '401', "a delete without logging in gets 401");
    
    $ET->ok_record_count(2, 'SPECIMEN_DATA', "specimen_no in ($nos)", "neither was deleted");
    
    $T->set_cookie("session_id", "SESSION-AUTHORIZER");
    
    my (@d) = $T->fetch_records("/specs/delete.json?specimen_id=$list", "delete both in the URL");
    
    cmp_ok( scalar(@d), '==', 2, "both deletions were reported" );
    
    $ET->ok_record_count(0, 'SPECIMEN_DATA', "specimen_no in ($nos)", "both were deleted");
    $ET->ok_record_count(0, 'SPECIMEN_MATRIX', "specimen_no in ($nos)",
			 "and their matrix rows");
    
    # The DELETE method is accepted as well.
    
    my ($r3) = $T->send_records("/specs/addupdate.json", "add a specimen to delete",
				json => [ { specimen_code => 'TEST DEL 3', taxon_id => $TID_2,
					    reference_id => 'ref:5041' } ]);
    
    my $no3 = id_no($r3 && $r3->{oid});
    
    $T->server_request('delete', "/specs/delete.json?specimen_id=spm:$no3",
		       "delete with method DELETE");
    
    $ET->ok_record_count(0, 'SPECIMEN_DATA', "specimen_no = $no3",
			 "the specimen was deleted with method DELETE");
    
    my ($m3) = $T->fetch_nocheck("/specs/delete.json?specimen_id=spm:99999999",
				 "delete a specimen that does not exist");
    
    $T->ok_response_code($m3, '400', "deleting a specimen that does not exist gets 400");
    $T->ok_error_like($m3, qr{E_NOT_FOUND}, "and E_NOT_FOUND");
};


# A specimen is identified by taxon_id, by taxon_name, or by occurrence_id. One with none of
# these, or with a name that is not in the database and no collection, is rejected.

subtest 'identification' => sub {
    
    $T->set_cookie("session_id", "SESSION-AUTHORIZER");
    
    my ($occurrence_no) = $ET->dbh->selectrow_array("
		SELECT occurrence_no FROM $TABLE{OCCURRENCE_DATA} LIMIT 1");
    
    ok( $occurrence_no, "found an occurrence in the test table" ) || return;
    
    my ($r1) = $T->send_records("/specs/addupdate.json", "add a specimen of an occurrence",
				json => [ { specimen_code => 'TEST OCC 1', reference_id => 'ref:5041',
					    occurrence_id => "occ:$occurrence_no" } ]);
    
    is( $r1 && $r1->{qid}, "occ:$occurrence_no", "the specimen belongs to the occurrence" );
    
    my ($m2) = $T->send_data_nocheck("/specs/addupdate.json", "add with no identification",
				     json => [ { specimen_code => 'TEST NO IDENT',
						 reference_id => 'ref:5041' } ]);
    
    $T->ok_response_code($m2, '400', "a specimen with no identification gets 400");
    $T->ok_error_like($m2, qr{E_MISSING_IDENTIFICATION}, "and E_MISSING_IDENTIFICATION");
    
    my ($m3) = $T->send_data_nocheck("/specs/addupdate.json", "add with an unknown name",
				     json => [ { specimen_code => 'TEST UNKNOWN NAME',
						 taxon_name => 'Nosuchgenus nosuchspecies',
						 reference_id => 'ref:5041' } ]);
    
    $T->ok_response_code($m3, '400', "an unknown name with no collection gets 400");
    $T->ok_error_like($m3, qr{E_UNREGISTERED_TAXON}, "and E_UNREGISTERED_TAXON");
    
    $ET->ok_record_count(0, 'SPECIMEN_DATA', "specimen_id in ('TEST NO IDENT', 'TEST UNKNOWN NAME')",
			 "neither was stored");
};


# Switch the test tables back to the real ones when this file is done, so that later
# test files are not affected. [Added by Claude under the guidance of Michael
# McClennen]

END {
    $ET->release_module_tables($T) if $ET && $T;
}
