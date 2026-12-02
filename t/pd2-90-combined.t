# -*- mode: cperl -*-
#
# PBDB 1.2
# --------
#
# The purpose of this file is to test the operations /data1.2/combined/auto, which is used
# for auto-completion by Classic, Navigator, and other applications, combined/associated,
# which lists the records associated with bibliographic references, and combined/uploads,
# which lists the uploads to the database.
#
# Added by Claude under the guidance of Michael McClennen. This file replaces
# pb2-90-combined.t.
#
# These tests run against the live data, so they check that the results are consistent
# with each other and with the other operations rather than checking exact counts. Each
# subtest fetches everything it needs, and does not depend on the others.

use strict;

use Test::More tests => 9;

use lib qw(lib ../lib t);

use Tester;


# Use the following values in the tests. If these ever become unsuitable, they can be
# replaced with other values here.

my $PREFIX = 'cam';			# matches at least 3 intervals, taxa, and strata
my $PERSON = 'J Alroy';			# an initial and last name of a contributor
my $PERSON_ID = 'prs:4';		# and their identifier
my $TAXON = 't. rex';			# an abbreviated genus and a species
my $TAXON_NAME = 'Tyrannosaurus rex';	# the name it matches
my $STRATUM = 'Morrison';		# a formation
my $REF_NAME = 'Foote 1996';		# an author and year of at least two references
my $REF_ID = 'ref:40';			# a reference with taxa, a variant name, opinions,
					#   and collections

# The order in which the types are returned.

my %TYPE_ORDER = ( int => 1, txn => 2, str => 3, prs => 4, col => 5, ref => 6, cou => 7,
		   rgp => 8 );

# Start by creating an instance of the Tester class, with which to conduct the
# following tests.

my $T = Tester->new({ prefix => 'data1.2' });


# Return the type of a record from combined/auto or combined/associated, which is the
# prefix of its identifier.

sub rtype {
    
    my ($record) = @_;
    
    return ($record->{oid} // '') =~ /^(\w+)/ ? $1 : '';
}


# Return a hash of the number of records of each type.

sub type_counts {
    
    my %count;
    $count{rtype($_)}++ foreach @_;
    return \%count;
}


# Return true if the records are grouped by type, in the order the types are returned.

sub in_type_order {
    
    my @order = map { $TYPE_ORDER{rtype($_)} // 99 } @_;
    
    return ! grep { $order[$_] < $order[$_-1] } 1..$#order;
}


# Return the records fetched by the specified URL, allowing an empty result.

sub fetch_any {
    
    my ($url, $label) = @_;
    
    local $Test::Builder::Level = $Test::Builder::Level + 1;
    
    return $T->fetch_records($url, $label, { no_records_ok => 1 });
}


# Check the default types of combined/auto, and the limit, which applies to each type. The
# limit was applied to the whole list as well, so that only the first type or two were
# returned, and 'limit=all' got a 500 response.

subtest 'auto: types and limit' => sub {
    
    my @default = $T->fetch_records("/combined/auto.json?name=$PREFIX", "default");
    my $count = type_counts(@default);
    
    ok( ! grep( { ! /^(?:int|str|prs|txn)$/ } keys %$count ), "the default types are int, str, prs, txn" );
    ok( ! grep( { $_ > 10 } values %$count ), "with at most 10 of each" );
    ok( $count->{int} && $count->{txn} && $count->{str}, "and records of each type that matches" );
    ok( in_type_order(@default), "grouped by type" );
    
    my @three = $T->fetch_records("/combined/auto.json?name=$PREFIX&limit=3", "limit=3");
    my $three = type_counts(@three);
    
    foreach my $type ( sort keys %$count )
    {
	my $expected = $count->{$type} < 3 ? $count->{$type} : 3;
	is( $three->{$type} // 0, $expected, "limit=3 gives up to 3 records of type '$type'" );
    }
    
    my @all = $T->fetch_records("/combined/auto.json?name=$PREFIX&limit=all", "limit=all");
    my $all = type_counts(@all);
    
    ok( $all->{txn} > 10, "limit=all gives more than 10 of a type with many matches" );
    
    my @upper = $T->fetch_records("/combined/auto.json?name=\U$PREFIX", "upper case");
    
    is_deeply( [ map { $_->{oid} . $_->{nam} } @upper ], [ map { $_->{oid} . $_->{nam} } @default ],
	       "the match ignores case" );
};


# Check each type of combined/auto.

subtest 'auto: each type' => sub {
    
    my ($int) = $T->fetch_records("/combined/auto.json?name=jurassic&type=int", "int");
    
    is( $int && $int->{nam}, 'Jurassic', "int: an interval" );
    ok( $int && $int->{eag} > $int->{lag}, "with its ages" );
    
    my @txn = $T->fetch_records("/combined/auto.json?name=$TAXON&type=txn", "txn");
    
    ok( grep( { $_->{nam} eq $TAXON_NAME } @txn ), "txn: an abbreviated genus and species" );
    ok( ! grep( { rtype($_) ne 'txn' } @txn ), "and only taxa" );
    
    my @str = $T->fetch_records("/combined/auto.json?name=$STRATUM&type=str", "str");
    my @strc = $T->fetch_records("/combined/auto.json?name=$STRATUM&type=str&show=countries",
				 "str with countries");
    
    ok( grep( { $_->{nam} eq $STRATUM && $_->{rnk} } @str ), "str: a stratum with its rank" );
    like( $str[0]{cc2}, qr{ ^ [A-Z][A-Z0-9] (?: , | $ ) }xs, "and its country codes" );
    like( $strc[0]{cc2}, qr{ [a-z] }xs, "show=countries gives the country names" );
    
    my @prs = $T->fetch_records("/combined/auto.json?name=$PERSON&type=prs", "prs");
    
    ok( grep( { $_->{oid} eq $PERSON_ID } @prs ), "prs: a contributor by initial and name" );
    
    my @col = $T->fetch_records("/combined/auto.json?name=$PREFIX&type=col", "col");
    
    ok( @col && ! grep( { rtype($_) ne 'col' || $_->{nam} !~ /$PREFIX/i } @col ), "col: collections" );
    
    my @ref = $T->fetch_records("/combined/auto.json?name=$REF_NAME&type=ref", "ref");
    my ($author, $year) = split / /, $REF_NAME;
    
    ok( @ref >= 2 && ! grep( { rtype($_) ne 'ref' || $_->{nam} !~ /$author.*$year/ } @ref ),
	"ref: references by author and year" );
    
    my @noyear = fetch_any("/combined/auto.json?name=$author&type=ref", "ref without year");
    
    is( scalar(@noyear), 0, "and none without a year" );
    
    # The countries had no record type, and the research groups were in the order of a
    # hash.
    
    my @cou = $T->fetch_records("/combined/auto.json?name=can&type=cou&vocab=pbdb", "cou");
    
    ok( grep( { $_->{name} eq 'Canada' && $_->{cc_list} eq 'CA' } @cou ), "cou: a country with its code" );
    ok( ! grep( { ($_->{record_type} // '') ne 'cou' } @cou ), "and its record type" );
    
    my @rgp = $T->fetch_records("/combined/auto.json?name=pal&type=rgp", "rgp");
    my @names = map { $_->{nam} } @rgp;
    
    ok( @rgp >= 2, "rgp: research groups" );
    is_deeply( \@names, [ sort @names ], "in alphabetical order" );
    
    my @nav = $T->fetch_records("/combined/auto.json?name=$PREFIX&type=nav", "nav");
    my $nav = type_counts(@nav);
    
    ok( ! grep( { ! /^(?:int|str|prs|txn|cou|rgp)$/ } keys %$nav ), "type=nav gives the types for Navigator" );
    ok( in_type_order(@nav), "grouped by type" );
};


# Check the parameter 'interval' of combined/auto, which selects collections from an
# interval.

subtest 'auto: interval' => sub {
    
    my @all = $T->fetch_records("/combined/auto.json?name=$PREFIX&type=col&limit=all", "all");
    my @jur = fetch_any("/combined/auto.json?name=$PREFIX&type=col&limit=all&interval=Jurassic",
			"Jurassic");
    my @byid = fetch_any("/combined/auto.json?name=$PREFIX&type=col&limit=all&interval=int:15",
			 "Jurassic by identifier");
    
    my %all = map { $_->{oid} => 1 } @all;
    
    ok( @jur && @jur < @all, "interval selects some of the collections" );
    ok( ! grep( { ! $all{$_->{oid}} } @jur ), "from those matching the name" );
    is_deeply( [ map { $_->{oid} } @byid ], [ map { $_->{oid} } @jur ], "the identifier gives the same" );
    
    $T->fetch_nocheck("/combined/auto.json?name=$PREFIX&type=col&interval=Nosuch", "bad interval");
    
    $T->ok_response_code('400', "an unknown interval gets a 400 response");
};


# Check the bad values of combined/auto.

subtest 'auto: bad values' => sub {
    
    my @two = fetch_any("/combined/auto.json?name=ca", "two letters");
    
    is( scalar(@two), 0, "fewer than three letters give nothing" );
    
    my @bad = fetch_any("/combined/auto.json?name=$PREFIX&type=foo", "bad type");
    
    is( scalar(@bad), 0, "a bad type gives nothing" );
    $T->ok_warning_like(qr{type}, "with a warning");
    
    $T->fetch_nocheck("/combined/auto.json?name=$PREFIX&foo=bar", "bad parameter");
    
    $T->ok_response_code('400', "an unknown parameter gets a 400 response");
};


# Check the records of combined/associated against the other operations. A variant name
# was given the identifier of its original name, with the type 'var'; 'tid' was given for
# every taxon, and as a number.

subtest 'associated: records' => sub {
    
    my @all = $T->fetch_records("/combined/associated.json?ref_id=$REF_ID", "all types");
    my $count = type_counts(@all);
    
    ok( $count->{txn} && $count->{var} && $count->{opn} && $count->{col}, "every type is given by default" );
    ok( ! grep( { $_->{rid} ne $REF_ID } @all ), "every record has the reference" );
    
    my @colls = $T->fetch_records("/colls/list.json?any_ref_id=$REF_ID", "colls/list");
    
    is_deeply( [ sort { $a cmp $b } map { $_->{oid} } grep { rtype($_) eq 'col' } @all ],
	       [ sort { $a cmp $b } map { $_->{oid} } @colls ],
	       "the collections are those of colls/list with any_ref_id" );
    
    my ($ref) = $T->fetch_records("/refs/single.json?id=$REF_ID&show=counts", "refs/single");
    
    is( $count->{opn}, $ref->{rcp}, "the number of opinions is that of refs/single" );
    
    # The number of each taxon is that of the name given, as a variant: for 'txn' the
    # original name, and for 'var' the variant. taxa/single gives that name when asked for
    # it with the prefix 'var:'.
    
    foreach my $r ( grep { rtype($_) =~ /^(?:txn|var)$/ } @all )
    {
	my ($num) = $r->{oid} =~ /(\d+)$/;
	my ($taxon) = $T->fetch_records("/taxa/single.json?id=var:$num", "taxa/single var:$num");
	
	is( $taxon && $taxon->{nam}, $r->{nam}, "$r->{oid} is the identifier of '$r->{nam}'" );
	ok( ! defined $r->{tid}, "with no 'tid', since it is the same" );
    }
    
    my ($opn) = grep { rtype($_) eq 'opn' } @all;
    my ($opinion) = $T->fetch_records("/opinions/single.json?id=$opn->{oid}", "opinions/single");
    
    is( $opinion && $opinion->{rid}, $REF_ID, "an opinion is from the reference" );
    is( $opinion && $opinion->{nam}, $opn->{nam}, "and about the name given" );
};


# Check the types, limit, order, and formats of combined/associated.

subtest 'associated: types, limit, formats' => sub {
    
    my @all = $T->fetch_records("/combined/associated.json?ref_id=$REF_ID", "all");
    my $all = type_counts(@all);
    
    my @col = $T->fetch_records("/combined/associated.json?ref_id=$REF_ID&type=col", "col");
    my @txnopn = $T->fetch_records("/combined/associated.json?ref_id=$REF_ID&type=txn,opn", "txn,opn");
    
    is_deeply( type_counts(@col), { col => $all->{col} }, "type=col gives the collections" );
    is_deeply( type_counts(@txnopn), { txn => $all->{txn}, var => $all->{var}, opn => $all->{opn} },
	       "type=txn,opn gives the taxa and opinions" );
    
    my @two = $T->fetch_records("/combined/associated.json?ref_id=$REF_ID&limit=2", "limit=2");
    my $two = type_counts(@two);
    
    is( ($two->{txn} // 0) + ($two->{var} // 0), 2, "limit=2 gives 2 taxa" );
    is( $two->{opn}, 2, "and 2 opinions" );
    is( $two->{col}, 2, "and 2 collections" );
    
    my ($other) = $T->fetch_records("/refs/list.json?ref_author=Foote&show=counts&limit=1", "another ref");
    my @both = $T->fetch_records("/combined/associated.json?ref_id=$other->{oid},$REF_ID&type=col",
				 "two references");
    my @rids = map { $_->{rid} } @both;
    my @order = map { /(\d+)$/ ? $1 : 0 } @rids;
    
    ok( ! grep( { $order[$_] < $order[$_-1] } 1..$#order ), "the records are grouped by reference" );
    
    my @txt = $T->fetch_records("/combined/associated.txt?ref_id=$REF_ID&type=txn", "txt");
    my @ext = $T->fetch_records("/combined/associated.txt?ref_id=$REF_ID&type=txn&extids", "extids");
    
    ok( @txt && ! grep( { $_->{record_id} !~ /^\d+$/ } @txt ), "txt gives numeric identifiers" );
    ok( @ext && ! grep( { $_->{record_id} !~ /^(?:txn|var):\d+$/ } @ext ), "extids gives them with prefixes" );
    
    my @bad = ( [ "ref_id=foo", "a bad reference" ], [ "ref_id=$REF_ID&type=foo", "a bad type" ],
		[ "type=col", "no reference" ] );
    
    foreach my $b ( @bad )
    {
	$T->fetch_nocheck("/combined/associated.json?$b->[0]", $b->[1]);
	$T->ok_response_code('400', "$b->[1] gets a 400 response");
    }
};


# Check combined/uploads. Every request got a 500 response, because the table of
# stratigraphic names has no column 'upload'.

subtest 'uploads' => sub {
    
    my @all = $T->fetch_records("/combined/uploads.json", "all");
    my @names = map { $_->{name} } @all;
    
    ok( @all, "the uploads are listed" );
    is_deeply( \@names, [ sort { $a cmp $b } @names ], "in order of name" );
    ok( ! grep( { $_ eq '' } @names ), "with no empty name" );
    
    my @dated = grep { my $r = $_; grep { $r->{$_} } qw(occs reids colls specs strata taxa opinions refs) } @all;
    
    is( scalar(@dated), scalar(@all), "each with the date of at least one kind of record" );
    
    my $first = $names[0];
    my $pattern = substr($first, 0, 2) . '%25';
    
    my @matched = $T->fetch_records("/combined/uploads.json?name=$pattern", "wildcard");
    
    ok( grep( { $_->{name} eq $first } @matched ), "a wildcard matches the name" );
    ok( ! grep( { lc substr($_->{name}, 0, 2) ne lc substr($first, 0, 2) } @matched ), "and no other" );
    
    $T->fetch_nocheck("/combined/uploads.json?name=no_such_upload_name", "unknown");
    
    $T->ok_response_code('404', "an unknown name gets a 404 response");
};


# Check the documentation of combined/auto, which described the limit as shared among the
# types, and of combined/associated, which described a parameter 'order' that does not
# exist.

subtest 'documentation' => sub {
    
    my $auto = $T->fetch_url("/combined/auto_doc.pod", "auto doc");
    my $assoc = $T->fetch_url("/combined/associated_doc.pod", "associated doc");
    
    like( $auto && $auto->content, qr{ for \s each \s type }xs, "auto: the limit applies to each type" );
    unlike( $auto && $auto->content, qr{ equal \s number }xs, "and is not shared" );
    unlike( $assoc && $assoc->content, qr{ B<C<order>> }xs, "associated: no parameter 'order'" );
};


# Check that the formats give the same records.

subtest 'formats' => sub {
    
    my @json = $T->fetch_records("/combined/auto.json?name=$PREFIX&vocab=pbdb", "json");
    my @txt = $T->fetch_records("/combined/auto.txt?name=$PREFIX", "txt");
    
    is_deeply( [ map { $_->{name} } @txt ], [ map { $_->{name} } @json ], "txt gives the same records as json" );
};
