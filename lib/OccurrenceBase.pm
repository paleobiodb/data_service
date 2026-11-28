# The Paleobiology Database
# 
#   OccurrenceBase.pm
#
# The routines in this module are intended to be used both by the API and by Classic to
# handle occurrences.

package OccurrenceBase;

use strict;

use base 'Exporter';

our (@EXPORT_OK) = qw(initializeModifiers parseIdentifiedName constructIdentifiedName
		      matchIdentifiedName matchExactName findParentTaxon
		      splitTaxonName computeTaxonMatch hashIdentification defaultSpeciesName);

use TableDefs qw(%TABLE);
use CoreTableDefs;
use TaxonDefs qw(%TAXON_RANK);
use List::Util qw(any);

use namespace::clean;

our (%OCC_RESO_RE, $HASH_MODULUS);

BEGIN {
    # The environment variable is supposed to hold a random value established when the
    # container starts. If not, default to this hard-coded value.
    $HASH_MODULUS = $ENV{HASH_MODULUS} || 347215;
}


# initializeModifiers ( dbh )
#
# This method must be called prier to any call to 'parseIdentifiedName'. It queries the
# database for the column definitions of the '%_reso' columns from the occurrences
# table, and generates regular expressions for recognizing the corresponding modifiers.

sub initializeModifiers {

    my ($dbh) = @_;

    # Skip this step if we have already done the initialization.
    
    return if $OCC_RESO_RE{genus};
    
    # For each of the four name components, generate a regular expression to recognize
    # its modifiers.
    
    foreach my $field ( qw(genus subgenus species subspecies) )
    {
	# Fetch the column definition from the database.
	
	my ($name, $definition) = $dbh->selectrow_array("
	SHOW COLUMNS FROM $TABLE{OCCURRENCE_DATA} like '${field}_reso'");
	
	# Extract the list of allowed modifiers. Skip the empty string, and also '"',
	# and 'informal'.
	
	my @modifier_list = grep { $_ && $_ ne 'informal' && $_ ne '"' &&
		$_ ne 'sensu stricto' && $_ ne 'sensu lato' } $definition =~ /'(.*?)'/g;
	
	my $regex_source = join('|', @modifier_list);
	
	# The characters ? and . should be put inside [] in order to effectively quote
	# them.
	
	$regex_source =~ s/([.?])/[$1]/g;
	
	# The regex for genus should match an optional period after 'ex' in 'ex gr.'.
	
	if ( $field eq 'genus' )
	{
	    $regex_source =~ s/ex gr/ex[.]? gr/;
	    $OCC_RESO_RE{$field} = qr{^\s*($regex_source)\s*(.*)};
	}
	
	# The regex for subgenus must match the '(' after the modifier.
	
	elsif ( $field eq 'subgenus' )
	{
	    $OCC_RESO_RE{$field} = qr{^\s*($regex_source)\s*([(].*)};
	}
	
	# The regex for species should match an optional period after 'ex' in 'ex gr.'.
	
	elsif ( $field eq 'species' )
	{
	    $regex_source =~ s/ex gr[.]/ex[.]? gr[.]/;
	    $OCC_RESO_RE{$field} = qr{^\s*($regex_source)\s*(.*)};
	}
	
	# The regex for 'subspecies' should match an optional period after 'var',
	# 'forma', 'morph', and 'mut', and should match prefixes of these as well.
	# [Changed by Claude under the guidance of Michael McClennen: a prefix of 'morph'
	# must be at least 'mo', and one of 'mut' at least 'mu', because 'm' could be
	# either.]
	
	elsif ( $field eq 'subspecies' )
	{
	    $regex_source =~ s/var/va?r?[.]?/;
	    $regex_source =~ s/forma/fo?r?m?a?[.]?/;
	    $regex_source =~ s/morph/mor?p?h?[.]?/;
	    $regex_source =~ s/mut/mut?[.]?/;
	    
	    # [Changed by Claude under the guidance of Michael McClennen: the modifier
	    # must end with a period or question mark, or be followed by whitespace or the
	    # end of the name. Otherwise the abbreviations matched the beginning of a
	    # subspecies name, so that 'vulgaris', for example, became the modifier 'v'
	    # and the name 'ulgaris'.]
	    
	    $OCC_RESO_RE{$field} = qr{^\s*($regex_source)(?:(?<=[.?])|(?=\s|$))\s*(.*)};
	}
    }
}


# parseIdentifiedName ( identified_name, options )
#
# Parse the specified name into the various name components and modifiers. Return
# the standard eight name fields, or else an object containing an error message.
#
# Accepted options:
#
# loose       If true, bad capitalization is accepted and corrected, and 'sp.'
#               is accepted as well.
# wildcards   If true, wildcards are accepted in names.
# debug_out   If nonempty, it must be a blessed reference that has a 'debug_line' method.

sub parseIdentifiedName {

    my ($identified_name, $options) = @_;
    
    # The following variables will be filled in by the name parsing algorithm below.
    
    my ($genus_name, $genus_reso, $subgenus_name, $subgenus_reso);
    my ($species_name, $species_reso, $subspecies_name, $subspecies_reso);
    
    $options ||= { };
    
    # Quick check for empty names.
    
    unless ( $identified_name )
    {
	return ('', '', '', '', '', '', '', '');
    }

    # Immediately reject any name that does not have at least two letters in a row.
    
    unless ( $identified_name =~ /[a-zA-Z]{2}/ )
    {
	return { error => "Names must contain at least two letters in a row" };
    }
    
    # Reject names that contain wildcards unless that is explicitly allowed.
    
    unless ( $options->{wildcards} || $identified_name !~ /[%_]|^\s*[A-Z][.] / )
    {
	return { error => "Wildcards are not allowed" };
    }
    
    # If the name is syntactically correct without modifiers, split it and return it.
    
    if ( my @components = quickParseIdentifiedName($identified_name) )
    {
	$options->{debug_out}->debug_line("Quick Parse\n") if $options->{debug_out};
	
	return @components;
    }
    
    $options->{debug_out}->debug_line("Slow Parse\n") if $options->{debug_out};
    
    # Otherwise, prepare to parse the identified name by trimming whitespace.
    
    $identified_name =~ s/^\s+//;
    $identified_name =~ s/\s+$//;
    
    my $name = $identified_name;
    
    # Check for the following name modifiers:
    #
    # n. gen
    # n. subgen
    # n. sp
    # n. subsp/n. ssp
    # sensu stricto
    # sensu lato
    # s. s.
    # s. l.
    # 
    # These have an unambiguous meaning wherever they occur. They may contain arbitrary
    # whitespace. Removing them may leave extra spaces in the name, which is one reason
    # why the regexes used below accept extra whitespace. For efficiency, we start with
    # a single regexp that will recognize any of them using a permissive match. We try
    # to recognize obvious misspellings too.
    
    my ($sensu, $nperiod, $allquotes);
    
    if ( $name =~ / \bn[.] \s* [sg][a-z]+[.] | \bs[.] \s* [sl][.] | \bsp[.]? \s* nov[.]? |
		    \bsens?u? \s* strict?o? | \bsens?u? \s* lato? /xs )
    {
	if ( $name =~ /(.*)n[.]\s*gen[.](.*)/ )
	{
	    $genus_reso = "n. gen.";
	    $nperiod = "n. gen.";
	    $name = "$1 $2";
	}
	
	if ( $name =~ /(.*)n[.]\s*su?b?gen[.](.*)/ )
	{
	    $subgenus_reso = "n. subgen.";
	    $nperiod = "n. subgen.";
	    $name = "$1 $2";
	}
	
	if ( $name =~ /(.*)n[.]\s*sp[.](.*)/ )
	{
	    $species_reso = "n. sp.";
	    $nperiod = "n. sp.";
	    $name = "$1 $2";
	}
	
	elsif ( $name =~ /(.*)\bsp[.]?\s*nov[.]?(.*)/ )
	{
	    $species_reso = "n. sp.";
	    $nperiod = "sp. nov.";
	    $name = "$1 $2";
	}
	
	if ( $name =~ /(.*)n[.]\s*(?:su?bsp|ssp)[.](.*)/ )
	{
	    $subspecies_reso = "n. ssp.";
	    $nperiod = "n. ssp.";
	    $name = "$1 $2";
	}
	
	if ( $name =~ /(.*)s[.]\s*s[.](.*)/ )
	{
	    $sensu = 'sensu stricto';
	    $name = "$1 $2";
	}

	if ( $name =~ /(.*)s[.]\s*l[.](.*)/ )
	{
	    $sensu = 'sensu lato';
	    $name = "$1 $2";
	}

	if ( $name =~ /(.*)sens?u?\s*strict?o?(.*)/ )
	{
	    $sensu = 'sensu stricto';
	    $name = "$1 $2";
	}

	if ( $name =~ /(.*)sens?u?\s*lato?(.*)/ )
	{
	    $sensu = 'sensu lato';
	    $name = "$1 $2";
	}
    }
    
    # If the entire name is enclosed in quotation marks, all of the individual modifiers
    # will be '"'.
    
    if ( $name =~ /^"(.*)"$/ )
    {
	$name = $1;
	$allquotes = 1;
    }
    
    # Now deconstruct the name component by component. Start with the genus and any
    # qualifier that may precede it.
    
    if ( $name =~ $OCC_RESO_RE{genus} )
    {
	if ( $genus_reso )
	{
	    return { error => "Conflicting genus modifiers '$genus_reso' and '$1'" };
	}
	
	$genus_reso = $1;
	$name = $2;
	
	$genus_reso = 'ex gr.' if $genus_reso eq 'ex. gr.';
	
	# [Added by Claude under the guidance of Michael McClennen: two modifiers in a row
	# are an error. The second was taken to be the genus name, which gave the message
	# "Bad capitalization on genus name".]
	
	if ( $name =~ $OCC_RESO_RE{genus} )
	{
	    return { error => "You cannot specify '$genus_reso' and '$1' together" };
	}
    }
    
    if ( $options->{wildcards} && $name =~ /^\s*[A-Z][.]\s/ )
    {
	$name =~ s/^\s*([A-Z])[.]/$1%/;
    }
    
    if ( $name =~ /^\s*<(.*?\S.*?)>\s*(.*)/ )
    {
	if ( $genus_reso )
	{
	    return { error => "Conflicting genus modifiers '$genus_reso' and '<>'" };
	}
	
	$genus_reso = 'informal';
	$genus_name = $1;
	$name = $2;
    }
    
    # [Changed by Claude under the guidance of Michael McClennen: the name must be
    # followed by whitespace, a parenthesis, or the end. A name such as 'Tyrann0saurus'
    # was split after the letters, and the rest was reported as an invalid species name.]
    
    elsif ( $name =~ /^\s*("?)([A-Za-z%_]+)("?)(?=[\s(]|$)\s*(.*)/ )
    {
	if ( $1 || $3 || $allquotes )
	{
	    if ( $genus_reso )
	    {
		return { error => "Conflicting genus modifiers '$genus_reso' and '\"\"'" };
	    }
	    
	    else
	    {
		$genus_reso = '"';
	    }
	}
	
	$genus_name = $2;
	$name = $4;
    }
    
    elsif ( $name =~ /^(\S+)/ )
    {
	return { error => "Invalid genus name '$1'" };
    }
    
    else
    {
	return { error => "Could not resolve genus name" };
    }
    
    if ( $genus_name && $genus_reso ne 'informal' )
    {
	unless ( $options->{loose} || $genus_name =~ /^[A-Z%_][a-z%_]+$/ )
	{
	    return { error => "Bad capitalization on genus name" };
	}
	
	else
	{
	    $genus_name = ucfirst(lc($genus_name));
	}
    }
    
    # Continue with a possible subgenus and preceding qualifier.
    
    # [Added by Claude under the guidance of Michael McClennen: two modifiers in a row
    # before a subgenus are an error. They gave the message "Could not resolve subgenus".]
    
    if ( $name =~ $OCC_RESO_RE{species} )
    {
	my ($first, $rest) = ($1, $2);
	
	if ( $rest =~ $OCC_RESO_RE{subgenus} )
	{
	    return { error => "You cannot specify '$first' and '$1' together" };
	}
    }
    
    if ( $name =~ $OCC_RESO_RE{subgenus} )
    {
	if ( $subgenus_reso )
	{
	    return { error => "Conflicting subgenus modifiers '$subgenus_reso' and '$1'" };
	}
	
	$subgenus_reso = $1;
	$name = $2;
    }
    
    if ( $name =~ /^[(]<(.*?\S.*?)>[)]\s*(.*)/ )
    {
	if ( $subgenus_reso )
	{
	    return { error => "Conflicting subgenus modifiers '$subgenus_reso' and '<>'" };
	}
	
	$subgenus_reso = 'informal';
	$subgenus_name = $1;
	$name = $2;
    }
    
    elsif ( $name =~ /^[(]("?)([A-Za-z%_]+)("?)[)]\s*(.*)/ )
    {
	if ( $1 || $3 || $allquotes )
	{
	    if ( $subgenus_reso )
	    {
		return { error => "Conflicting subgenus modifiers '$subgenus_reso' and '\"\"'" };
	    }
	    
	    else
	    {
		$subgenus_reso = '"';
	    }
	}
	
	$subgenus_name = $2;
	$name = $4;
    }
    
    # [Changed by Claude under the guidance of Michael McClennen: the message names what
    # is inside the parentheses. It named the first word after the '(', including the ')'
    # or anything else that followed. A modifier inside the parentheses gets a hint, and a
    # missing ')' is reported as such.]
    
    elsif ( $name =~ /^[(]\s*([^)]*?)\s*[)]/ )
    {
	my $content = $1;
	
	return { error => "Missing subgenus name" } if $content eq '';
	
	if ( $content =~ /^(.*\S)\s+([A-Za-z]+)$/ )
	{
	    my ($modifier, $subgenus) = ($1, $2);
	    
	    if ( "$modifier ($subgenus)" =~ $OCC_RESO_RE{subgenus} )
	    {
		return { error => "The modifier '$modifier' must come before the parenthesis, " .
			     "as in '$modifier ($subgenus)'" };
	    }
	}
	
	return { error => "Invalid subgenus name '$content'" };
    }
    
    elsif ( $name =~ /^[(]\s*(\S*)/ )
    {
	return { error => "Missing ')' after the subgenus name '$1'" };
    }
    
    elsif ( $name =~ /[(]/ )
    {
	return { error => "Could not resolve subgenus" };
    }
    
    else
    {
	$subgenus_name ||= '';
    }
    
    if ( $subgenus_name && $subgenus_reso ne 'informal' )
    {
	unless ( $options->{loose} || $subgenus_name =~ /^[A-Z%_][a-z%_]+$/ )
	{
	    return { error => "Bad capitalization on subgenus" };
	}
	
	else
	{
	    $subgenus_name = ucfirst(lc($subgenus_name));
	}
    }
    
    # Handle the case of "Somegenus sp. cf. S. somespecies"

    if ( $name =~ /^\s*sp[.]\s*(cf[.]|aff[.])(.*)/ )
    {
	$name = "$1$2";
    }
    
    # Continue with a species name and any qualifier that may precede it.
    
    if ( $name =~ $OCC_RESO_RE{species} )
    {
	if ( $species_reso )
	{
	    return { error => "Conflicting species modifiers '$species_reso' and '$1'" };
	}
	
	$species_reso = $1;
	$name = $2;
	
	# [Added by Claude under the guidance of Michael McClennen: two modifiers in a row
	# are an error. The second was taken to be the species name.]
	
	if ( $name =~ $OCC_RESO_RE{species} )
	{
	    return { error => "You cannot specify '$species_reso' and '$1' together" };
	}
    }
    
    if ( ($species_reso eq 'cf.' || $species_reso eq 'aff.') &&
	 $name =~ /([A-Z])[.]\s*(.*)/ )
    {
	if ( $1 ne substr($genus_name, 0, 1) )
	{
	    return { error => "Genus initial after '$species_reso' did not match genus" };
	}

	$name = $2;
    }
    
    if ( $name =~ /^<(.*?\S.*?)>\s*(.*)/ )
    {
	if ( $species_reso )
	{
	    return { error => "Conflicting species modifiers '$species_reso' and '<>'" };
	}
	
	$species_reso = 'informal';
	$species_name = $1;
	$name = $2;
    }
    
    # [Changed by Claude under the guidance of Michael McClennen: the name must be
    # followed by whitespace or the end. A name such as 'rex0' was split after the
    # letters.]
    
    elsif ( $name =~ /^("?)([A-Za-z%_.]+)("?)(?=\s|$)\s*(.*)/ )
    {
	if ( $1 || $3 || $allquotes )
	{
	    if ( $species_reso )
	    {
		return { error => "Conflicting species modifiers '$species_reso' and '\"\"'" };
	    }
	    
	    else
	    {
		$species_reso = '"';
	    }
	}
	
	$species_name = $2;
	$name = $4;
    }
    
    elsif ( $name =~ /^(\S+)/ )
    {
	return { error => "Invalid species name '$1'" };
    }
    
    # [Changed by Claude under the guidance of Michael McClennen: a genus without a
    # species is accepted, with or without modifiers, as it is by
    # quickParseIdentifiedName. For example, 'cf. Tyrannosaurus' was rejected although
    # 'Tyrannosaurus' was not. A species modifier without a species name, and a new genus
    # or subgenus without a species, are still errors, even with 'loose'.]
    
    elsif ( $species_reso || $genus_reso eq 'n. gen.' || $subgenus_reso eq 'n. subgen.' )
    {
	return { error => "Missing species name" };
    }
    
    if ( $species_name && $species_reso ne 'informal' )
    {
	if ( $species_name =~ / ^ ( ss?pp?[.]? | ind(?:et)?[.]? | sens?u?[.]? | .*[.] |
				    [a-z][a-z]? | var | forma | morph | mut ) $ /x )
	{
	    if ( $species_reso )
	    {
		return { error => "Invalid combination of '$species_reso' and '$species_name'" };
	    }
	    
	    if ( $species_name =~ /^ind(?:et)?[.]?$/i )
	    {
		$species_name = 'indet.';
	    }
	    
	    # [Changed by Claude under the guidance of Michael McClennen: these two
	    # patterns are anchored at the end. Without that, the first one matched 'spp.'
	    # as well, which became 'sp.', and any other word ending in a period that
	    # began with 'sp' did too.]
	    
	    elsif ( $species_name =~ /^ss?p[.]?$/i )
	    {
		$species_name = 'sp.';
	    }

	    elsif ( $species_name =~ /^ss?pp[.]?$/i )
	    {
		$species_name = 'spp.';
	    }

	    elsif ( $species_name =~ / ^ (var | forma | morph | mut) $/x )
	    {
		return { error => "Missing species name" };
	    }
	    
	    else
	    {
		return { error => "Invalid species name '$species_name'" };
	    }
	}
	
	elsif ( !( $options->{loose} || $species_name =~ /^[a-z%_]+$/) )
	{
	    return { error => "Bad capitalization on species name" };
	}

	else
	{
	    $species_name = lc($species_name);
	}
    }
    
    # Finish with a possible subspecies name and any qualifier that may precede it.
    
    if ( $name =~ $OCC_RESO_RE{subspecies} )
    {
	if ( $subspecies_reso )
	{
	    return { error => "Conflicting subspecies modifiers '$subspecies_reso' and '$1'" };
	}
	
	$subspecies_reso = $1;
	$name = $2;
	
	# Remove any trailing period from 'var', 'forma', 'morph' and 'mut',
	# because the database stores them bare.
	# [Changed by Claude under the guidance of Michael McClennen: an abbreviation such
	# as 'v.' or 'f.' is stored as the full word, because the database accepts only
	# those. It was stored as given.]
	
	if ( $subspecies_reso =~ qr{^(va?r?|fo?r?m?a?|mor?p?h?|mut?)[.]?$}xs )
	{
	    my $abbrev = $1;
	    
	    $subspecies_reso = $abbrev =~ /^v/  ? 'var'
			     : $abbrev =~ /^f/  ? 'forma'
			     : $abbrev =~ /^mo/ ? 'morph'
			     :                    'mut';
	}
	
	# [Added by Claude under the guidance of Michael McClennen: two modifiers in a row
	# are an error. Only a whole word counts as the second one, because the subspecies
	# pattern also matches the beginning of some names.]
	
	my ($word) = $name =~ /^\s*(\S+)/;
	
	if ( defined $word && $word =~ $OCC_RESO_RE{subspecies} && $2 eq '' )
	{
	    return { error => "You cannot specify '$subspecies_reso' and '$1' together" };
	}
	}
    
    # [Added by Claude under the guidance of Michael McClennen: 'm' or 'm.' is an error,
    # because it could be either 'morph' or 'mut'.]
    
    if ( $name =~ /^\s*(m[.]?)(?=\s|$)/ )
    {
	return { error => "Ambiguous subspecies modifier '$1': use 'morph' or 'mut'" };
    }
    
    if ( $name =~ /^<(.*?\S.*?)>\s*(.*)/ )
    {
	if ( $subspecies_reso )
	{
	    return { error => "Conflicting subspecies modifiers '$subspecies_reso' and '<>'" };
	}
	
	$subspecies_reso = 'informal';
	$subspecies_name = $1;
	$name = $2;
    }
    
    # [Changed by Claude under the guidance of Michael McClennen: the name must be
    # followed by whitespace or the end. A name such as 'nob1lis' was split after the
    # letters.]
    
    elsif ( $name =~ /^("?)([A-Za-z%_]+)("?)(?=\s|$)\s*(.*)/ )
    {
	if ( $1 || $3 || $allquotes )
	{
	    if ( $subspecies_reso )
	    {
		return { error => "Conflicting subspecies modifiers '$subspecies_reso' and '\"\"'" };
	    }
	    
	    # [Changed by Claude under the guidance of Michael McClennen: the modifier is
	    # '"', as for the other components. It was set to the quotation mark captured
	    # by the pattern, which is empty when the whole name is in quotation marks.]
	    
	    else
	    {
		$subspecies_reso = '"';
	    }
	}
	
	$subspecies_name = $2;
	$name = $4;
    }
    
    elsif ( $name && ! $species_name )
    {
	return { error => "Could not resolve species" };
    }
    
    # [Changed by Claude under the guidance of Michael McClennen: the message names the
    # first word, and says 'subspecies name' as the messages for the other components do.]
    
    elsif ( $name && $name =~ /^\s*(\S+)/ )
    {
	return { error => "Invalid subspecies name '$1'" };
    }
    
    elsif ( $subspecies_reso )
    {
	return { error => "Could not resolve subspecies" };
    }
    
    # [Added by Claude under the guidance of Michael McClennen: anything left after the
    # subspecies name is an error. It was ignored, so for example 'Genus species subspecies
    # extra' was parsed as 'Genus species subspecies'.]

    if ( defined $name && $name =~ /\S/ )
    {
	my $extra = $name =~ s/^\s+|\s+$//gr;
	return { error => "Unexpected text after the subspecies name: '$extra'" };
    }

    if ( $subspecies_name && $subspecies_reso ne 'informal' )
    {
	if ( $subspecies_name =~ / ^ ( [A-Za-z][A-Za-z]? | var | form?a? | morp?h? | mut ) $ /x )
	{
	    return { error => "Invalid subspecies name '$subspecies_name'" };
	}
	
	elsif ( !( $options->{loose} || $subspecies_name =~ /^[a-z%_]+$/ ) )
	{
	    return { error => "Bad capitalization on subspecies" };
	}

	else
	{
	    $subspecies_name = lc($subspecies_name);
	}
    }
    
    else
    {
	$subspecies_name ||= '';
    }
    
    no warnings 'uninitialized';

    if ( $subspecies_reso eq 'n. ssp.' && ! $subspecies_name )
    {
	return { error => "Invalid modifier 'n. ssp.'" };
    }
    
    if ( $subspecies_reso eq 'n. ssp.' && $species_reso )
    {
	return { error => "Conflicting modifiers '$species_reso' and 'n. ssp.'" };
    }
    
    if ( $subspecies_name && $species_reso eq 'n. sp.' )
    {
	return { error => "Invalid modifier 'n. sp.'" };
    }
    
    if ( $subspecies_name && $subgenus_reso eq 'n. subgen.' )
    {
	return { error => "Invalid modifier 'n. subgen." };
    }
    
    if ( $subspecies_name && $genus_reso eq 'n. gen.' )
    {
	return { error => "Invalid modifier 'n. gen.'" };
    }
    
    if ( $species_reso eq 'n. sp.' && (!$species_name || $species_name =~ /[.]/) )
    {
	return { error => "Invalid modifier 'n. sp.'" };
    }
    
    if ( $species_reso eq 'n. sp.' && $genus_reso eq 'informal' )
    {
	return { error => "Conflicting modifiers '<>' and 'n. sp.'" };
    }
    
    if ( $species_name && $genus_reso eq 'n. gen.' && $species_reso ne 'n. sp.' )
    {
	return { error => "You forgot to include 'n. sp.'" };
    }
    
    if ( $species_name && $subgenus_reso eq 'n. subgen.' && $species_reso ne 'n. sp.' )
    {
	return { error => "You forgot to include 'n. sp.'" };
    }
    
    if ( $subgenus_reso eq 'n. subgen.' && !$subgenus_name )
    {
	return { error => "Invalid modifier 'n. subgen.'" };
    }
    
    if ( $subgenus_reso eq 'n. subgen.' && $genus_reso eq 'informal' )
    {
	return { error => "Conflicting modifiers '<>' and 'n. subgen.'" };
    }
    
    if ( $subgenus_name && $genus_reso eq 'n. gen.' && $subgenus_reso ne 'n. subgen.' )
    {
	return { error => "You forgot to include 'n. subgen.'" };
    }
    
    # If the name contained one of 'sensu stricto', 's.s.', 'sensu lato', 's.l.', then
    # stuff that modifier wherever it fits. Start with the genus modifier if that is
    # empty.

    if ( $sensu )
    {
	if ( $nperiod )
	{
	    return { error => "Conflicting modifiers '$nperiod' and '$sensu'" };
	}
	
	elsif ( ! $genus_reso )
	{
	    $genus_reso = $sensu;
	}
	
	# [Changed by Claude under the guidance of Michael McClennen: the modifier goes
	# with the species only if there is a species name. A name without a species, such
	# as 'cf. Tyrannosaurus s.l.', put it there, and it was lost when the name was put
	# back together.]
	
	elsif ( $species_name && $species_name !~ /[.]$/ && ! $species_reso )
	{
	    $species_reso = $sensu;
	}
	
	elsif ( $subgenus_name && ! $subgenus_reso )
	{
	    $subgenus_reso = $sensu;
	}

	elsif ( $subspecies_name && ! $subspecies_reso )
	{
	    $subspecies_reso = $sensu;
	}
	
	else
	{
	    # [Changed by Claude under the guidance of Michael McClennen: added the genus
	    # modifier, which is the conflict when no other modifier is set. The message
	    # named an empty modifier.]
	    
	    my $conflict = $subspecies_reso || $subgenus_reso || $species_reso || $genus_reso;
	    
	    return { error => "Conflicting modifiers '$conflict' and '$sensu'" };
	}
    }
    
    # If we get here, then the name has been correctly parsed.
    
    if ( $options->{debug_out} )
    {
	my $string = join(' | ', $genus_name, $genus_reso, $subgenus_name, $subgenus_reso,
			  $species_name, $species_reso, $subspecies_name, $subspecies_reso);

	$options->{debug_out}->debug_line("$string\n");
    }
    
    return ($genus_name, $genus_reso, $subgenus_name, $subgenus_reso,
	    $species_name, $species_reso, $subspecies_name, $subspecies_reso);
}


# quickParseIdenifiedName ( identified_name )
#
# If the name is syntactically correct, has either a species name or else 'indet.',
# 'sp.' or 'spp.', and doesn't contain any modifiers, split it and return the components.
# Otherwise, return the empty list.

sub quickParseIdentifiedName {

    my ($name) = @_;
    
    # Check the name against the overall pattern. [Changed by Claude under the guidance of
    # Michael McClennen: a species or subspecies name must have at least three characters,
    # as in the full parser. Shorter ones were accepted here, and rejected there.]
    
    if ( $name =~  / ^ \s* ([A-Z%_][a-z%_]+) (?: \s+ [(]([A-Z%_][a-z%_]+)[)] )?
		     (?: \s+ ([a-z%_]{3,}|indet[.]|spp?[.]) )? (?: \s+ ([a-z%_]{3,}) )? \s* $ /xs )
    {
	my $genus = $1;
	my $subgenus = $2;
	my $species = $3;
	my $subspecies = $4;

	if ( $species =~ / ^ (var|forma|morph|mut|nov) $ /x )
	{
	    return ();
	}
	
	elsif ( $subspecies =~ / ^ (var|forma|morph|mut|nov) $ /x )
	{
	    return ();
	}
	
	# If we get here, then the name has been parsed correctly.
	
	# if ( $species =~ /^indet[.]$|^spp?[.]$/ )
	# {
	#     $species = '';
	# }
	
	return ($genus, '', $subgenus, '', $species, '', $subspecies, '');
    }
    
    # If the name couldn't pass the basic regex, send it to the full parser.
    
    else
    {
	return ();
    }
}


# defaultSpeciesName ( dbh, taxon_no )
#
# Return the species name for an occurrence, reidentification, or specimen that is
# identified to the specified taxon but not to a species: 'sp.' if the taxon is a genus or
# subgenus, and 'indet.' if it is above the genus level. A name that does not match any
# taxon is taken to be a genus.
#
# This is called only for names without a species, which are matched to taxa at the
# subgenus level or above. A species or subspecies name always has a species name.
# [Added by Claude under the guidance of Michael McClennen]
#
# [Added by Claude under the guidance of Michael McClennen: moved here from
# SpecimenEdit.pm, where it was the method default_species, so that CollectionEdit can use
# it too.]

sub defaultSpeciesName {
    
    my ($dbh, $taxon_no) = @_;
    
    return 'sp.' unless $taxon_no && $taxon_no =~ /^\d+$/;
    
    my ($rank) = $dbh->selectrow_array("
		SELECT taxon_rank FROM $TABLE{AUTHORITY_DATA} WHERE taxon_no = $taxon_no");
    
    return ! $rank || $rank eq 'genus' || $rank eq 'subgenus' ? 'sp.' : 'indet.';
}


# constructIdentifiedName ( genus_name, genus_reso, ... )
#
# Given the standard eight name components, put the identified name back together in a
# syntactically correct manner.

sub constructIdentifiedName {

    my ($genus_name, $genus_reso, $subgenus_name, $subgenus_reso,
	$species_name, $species_reso, $subspecies_name, $subspecies_reso) = @_;
    
    no warnings 'uninitialized';

    # Put the name components together along with their modifiers, moving modifiers
    # that start with either 'n.' or 'sensu' to the end of the name.
    
    my @end_mods;
    
    my $clean_name = combine_modifier($genus_name, $genus_reso, \@end_mods) || '';
    
    if ( $subgenus_name )
    {
	$clean_name .= " (" . combine_modifier($subgenus_name, $subgenus_reso, \@end_mods) . ")";
    }
    
    if ( $species_name )
    {
	$clean_name .= " " . combine_modifier($species_name, $species_reso, \@end_mods);
    }
    
    if ( $subspecies_name )
    {
	$clean_name .= " " . combine_modifier($subspecies_name, $subspecies_reso, \@end_mods);
    }
    
    # If the name starts and ends with quotation marks, take out any intermediate
    # quotation marks so that the entire name is quoted."
    
    if ( $clean_name =~ /^".*"$/ )
    {
	$clean_name =~ s/" "/ /g;
    }
    
    if ( @end_mods )
    {
	$clean_name .= " " . join(' ', @end_mods);
    }
    
    return $clean_name;
}


sub combine_modifier {
    
    my ($name, $modifier, $end_mod_list) = @_;
    
    return $name unless $modifier;
    
    if ( $modifier eq 'informal' )
    {
	return "<$name>";
    }
    
    elsif ( $modifier eq '"' )
    {
	return qq{"$name"};
    }
    
    elsif ( $modifier =~ /^n[.]|^sensu/ )
    {
	push @$end_mod_list, $modifier;
	return $name;
    }
    
    else
    {
	return "$modifier $name";
    }
}


# matchIdentifiedName ( dbh, debug_out, genus_name, subgenus_name, ... )
#
# Return a list of taxon numbers matching the specified name components from an
# occurrence or reidentification as closely as possible.
#
# If an exact match is found, it alone will be returned.
# 
# Otherwise, if a subspecies was specified and one or more matches to the species are
# found, they will be returned. Otherwise, if a species was specified and one or more
# matches to the genus/subgenus are found, they will be returned. The match algorithm
# accepts a genus match for the subgenus, and vice versa, in case the subgenus was
# promoted or the genus was demoted.

sub matchIdentifiedName {

    my ($dbh, $debug_out, $genus_name, $subgenus_name, $species_name, $subspecies_name) = @_;
    
    my ($sql, $result, @matches, @best_class, %duplicate);
    
    return () unless $genus_name;
    
    # If there are no wildcards, try for an exact match. If we get one, go on to the
    # filtering step. Look for duplicate names that have the same orig_no, because we
    # only want to return one of them.
    
    my $latin_name = $genus_name;
    $latin_name .= " ($subgenus_name)" if $subgenus_name;
    $latin_name .= " $species_name" if $species_name;
    $latin_name .= " $subspecies_name" if $subspecies_name;
    
    unless ( $latin_name =~ /[%_]/ )
    {
	my $qname = $dbh->quote($latin_name);
	
	$sql = "SELECT taxon_no, taxon_name, taxon_rank, orig_no, '40' as score
		FROM $TABLE{AUTHORITY_DATA} WHERE taxon_name = $qname";
	
	$debug_out->debug_line("$sql\n") if $debug_out;
	
	$result = $dbh->selectall_arrayref($sql, { Slice => {} });

	foreach my $match ( @$result )
	{
	    $duplicate{"$match->{taxon_name}:$match->{orig_no}"}++;
	}
    }
    
    # If didn't find an exact match, look for looser matches. These may not be
    # completely specified (i.e. only a species match with the subspecies missing, or
    # only a genus match with the species missing) or they may have the occurrence genus
    # as a subgenus or vice versa. Also handle the % and _ wildcards.
    #
    # [Changed by Claude under the guidance of Michael McClennen: $result is not set if the
    # name contains a wildcard, because the exact match is skipped. This test dereferenced
    # it anyway, which threw an exception for every name with a wildcard.]

    unless ( $result && @$result )
    {
	my ($opt_re, $req_re, $genus_re, $subgenus_re);
	
	# First generate regular expressions to match the various name components. The
	# species regular expression comes in two varieties: one where the species name
	# is required, and one where it is not. The subspecies name is always optional.
	
	if ( $genus_name =~ /[%_]/ )
	{
	    $genus_re = $genus_name =~ s/%/[a-zA-Z]*/gr;
	    $genus_re =~ s/_/[a-zA-Z]/g;
	}
	
	else
	{
	    $genus_re = $genus_name;
	}
	
	if ( $subgenus_name && $subgenus_name =~ /[%_]/ )
	{
	    # [Changed by Claude under the guidance of Michael McClennen: the pattern is
	    # generated from $subgenus_name, as for the genus above. The result of the
	    # substitution was discarded, so $subgenus_re was left empty.]
	    
	    $subgenus_re = $subgenus_name =~ s/%/[a-zA-Z]*/gr;
	    $subgenus_re =~ s/_/[a-zA-Z]/g;
	}
	
	else
	{
	    $subgenus_re = $subgenus_name;
	}
	
	if ( $subspecies_name )
	{
	    $opt_re = "( $species_name( $subspecies_name)?)?";
	    $req_re = " $species_name( $subspecies_name)?";
	}
	
	elsif ( $species_name )
	{
	    $opt_re = "( $species_name)?";
	    $req_re = " $species_name";
	}
	
	else
	{
	    $opt_re = '';
	    $req_re = '';
	}
	
	if ( $opt_re =~ /[%_]/ )
	{
	    $opt_re =~ s/%/[a-zA-Z]*/g;
	    $opt_re =~ s/_/[a-zA-Z]/g;
	    $req_re =~ s/%/[a-zA-Z]*/g;
	    $req_re =~ s/_/[a-zA-Z]/g;
	}
	
	# In constructing the query, we need to handle four different cases:
	
	# 1. If the identified name has a subgenus and species, we need to get the union
	# of four different queries. The first for names that start with the genus and
	# either match the subgenus exactly or else match the genus and species. The
	# second for names that start with the subgenus and either match the subgenus
	# exactly as a genus or else the subgenus as genus and the species. The third
	# for names that start with a different genus but match either the subgenus
	# exactly or the subgenus and the species. The fourth for names that start with
	# a different genus and match the given genus as a subgenus.
	
	if ( $subgenus_name && $species_name )
	{
	    $sql = "SELECT taxon_no, orig_no, taxon_name FROM $TABLE{AUTHORITY_DATA}
		WHERE taxon_name like '$genus_name%' and
		      (taxon_name rlike '^$genus_re\( [(]$subgenus_re\[)])?$opt_re\$' or
		       taxon_name rlike '^$genus_re [(][A-Za-z]+[)]$req_re\$')
		UNION
		SELECT taxon_no, orig_no, taxon_name FROM $TABLE{AUTHORITY_DATA}
		WHERE taxon_name like '$subgenus_name%' and
		      (taxon_name rlike '^$subgenus_re\$' or
		       taxon_name rlike '^$subgenus_re\( [(][A-Za-z]+[)])?$req_re\$')
		UNION
		SELECT taxon_no, orig_no, taxon_name FROM $TABLE{AUTHORITY_DATA}
		WHERE subgenus_index like '$subgenus_name' and
		      taxon_name rlike '[(]$subgenus_re\[)]$opt_re\$'
		UNION
		SELECT taxon_no, orig_no, taxon_name FROM $TABLE{AUTHORITY_DATA}
		WHERE subgenus_index like '$genus_name' and
		      taxon_name rlike '[(]$genus_re\[)]$opt_re\$'";
	}

	# 2. If the identified name has a species but no subgenus, we need to get
	# the union of just two queries. The first for names that start with the
	# genus and either match it exactly or else match the genus and species. The
	# second for names that start with a different genus and either match the
	# genus as subgenus exactly or else the genus as subgenus and the species.
    
	elsif ( $species_name )
	{
	    $sql = "SELECT taxon_no, orig_no, taxon_name FROM $TABLE{AUTHORITY_DATA}
		WHERE taxon_name like '$genus_name%' and
		      (taxon_name rlike '^$genus_re$opt_re\$' or
		       taxon_name rlike '^$genus_re [(][A-Za-z]+[)]$req_re\$')
		UNION
		SELECT taxon_no, orig_no, taxon_name FROM $TABLE{AUTHORITY_DATA}
		WHERE subgenus_index like '$genus_name' and
		      taxon_name rlike '[(]$genus_re\[)]$opt_re\$'";
	}
    
	# 3. If there is no species name, the queries are simpler.
	
	elsif ( $subgenus_name )
	{
	    $sql = "SELECT taxon_no, orig_no, taxon_name FROM $TABLE{AUTHORITY_DATA}
		WHERE taxon_name like '$genus_name%' and
		      taxon_name rlike '^$genus_re\( [(]$subgenus_re\[)])?\$'
		UNION
		SELECT taxon_no, orig_no, taxon_name FROM $TABLE{AUTHORITY_DATA}
		WHERE taxon_name like '$subgenus_name'
		      and taxon_name rlike '^$subgenus_re\$'
		UNION
		SELECT taxon_no, orig_no, taxon_name FROM $TABLE{AUTHORITY_DATA}
		WHERE subgenus_index like '$subgenus_name' and
		      taxon_name rlike '[(]$subgenus_re\[)]\$'
		UNION
		SELECT taxon_no, orig_no, taxon_name FROM $TABLE{AUTHORITY_DATA}
		WHERE subgenus_index like '$genus_name' and
		      taxon_name rlike '[(]$genus_re\[)]\$'";
	}
	
	# 4. With no subgenus name, even simpler.
	
	else
	{
	    $sql = "SELECT taxon_no, orig_no, taxon_name FROM $TABLE{AUTHORITY_DATA}
		WHERE taxon_name like '$genus_name' and
		      taxon_name rlike '^$genus_re\$'
		UNION
		SELECT taxon_no, orig_no, taxon_name FROM $TABLE{AUTHORITY_DATA}
		WHERE subgenus_index like '$genus_name' and
		      taxon_name rlike '[(]$genus_re\[)]\$'";
	}
	
	# Now execute the query
    
	$debug_out->debug_line("$sql\n") if $debug_out;
    
	$result = $dbh->selectall_arrayref($sql, { Slice => { } });
    
	# If we get no matches at all, return nothing.
    
	unless ( @$result )
	{
	    return ();
	}

	# Otherwise iterate through the results to compute the match score for each one.
	# Check to see if we found a match for both "Xxx" and "Xxx (Xxx)". If so, we
	# want to discard the second one unless the subgenus was explicitly specified in
	# which case we discard the first one. Also keep track of duplicate names with
	# the same orig_no. As above, we only want to return one from each set.
	
	my (%doubles, %singles);
	
	foreach my $match ( @$result )
	{
	    unless ( $match->{score} )
	    {
		my ($match_genus, $match_subgenus, $match_species, $match_subspecies) =
		    splitTaxonName($match->{taxon_name});
		
		$match->{score} = computeTaxonMatch($genus_name, $subgenus_name,
						    $species_name, $subspecies_name,
						    $match_genus, $match_subgenus,
						    $match_species, $match_subspecies);
		
		if ( $match_genus && $match_subgenus && $match_genus eq $match_subgenus &&
		     ! $match_species )
		{
		    $doubles{$match_genus} = 1;
		    $match->{is_double} = $match_genus;
		}
		
		elsif ( $match_genus && ! $match_subgenus && ! $match_species )
		{
		    $singles{$match_genus} = 1;
		    $match->{is_single} = $match_genus;
		}
	    }
	    
	    $duplicate{"$match->{taxon_name}:$match->{orig_no}"}++;
	}
	
	# If we found any "Xxx (Xxx)" matches, see which ones we need to keep.
	
	if ( %doubles )
	{
	    foreach my $match ( @$result )
	    {
		# [Changed by Claude under the guidance of Michael McClennen: $component is
		# declared once here. The 'elsif' below declared it a second time.]
		
		my $component;
		
		# If a subgenus was specified, and we have a double match, discard the single.
	    
		if ( $component = $match->{is_single} )
		{
		    if ( $component eq $subgenus_name && $doubles{$component} )
		    {
			$match->{score} = 0;
		    }
		}
	    
		# If a subgenus was not specified, and we have a single match, discard the
		# double.
	    
		elsif ( $component = $match->{is_double} )
		{
		    # [Changed by Claude under the guidance of Michael McClennen: added
		    # the parentheses around the last two clauses. Without them, the
		    # double was discarded whenever no subgenus was given, even if there
		    # was no single match to keep instead.]
		    
		    if ( $component eq $genus_name && $singles{$component} &&
			 ( ! $subgenus_name || $subgenus_name ne $component ) )
		    {
			$match->{score} = 0;
		    }
		}
	    }
	}    
    }
    
    # If we found any duplicate name/rank/orig_no, select the one corresponding to the
    # spelling_no as listed in the 'taxon_trees' table and discard the rest.
    
    foreach my $k ( keys %duplicate )
    {
	if ( $duplicate{$k} > 1 )
	{
	    my ($name, $orig_no) = split(/:/, $k);
	    
	    $sql = "SELECT spelling_no FROM $TABLE{TAXON_TREES} WHERE orig_no = '$orig_no'";
	    
	    $debug_out->debug_line("$sql\n") if $debug_out;
	    
	    my ($spelling_no) = $dbh->selectrow_array($sql);

	    if ( any { $_->{taxon_no} eq $spelling_no } @$result )
	    {
		foreach my $match ( @$result )
		{
		    if ( $match->{taxon_name} eq $name &&
			 $match->{taxon_no} ne $spelling_no )
		    {
			$match->{score} = 0;
		    }
		}
	    }
	}
    }
    
    # Sort the matches in order, discarding any with a score of 0.
    
    @matches = sort { $b->{score} <=> $a->{score} } grep { $_->{score} > 0 } @$result;
    
    # If both a genus and a subgenus of that genus were matched, discard the genus,
    # because the subgenus is the more specific match. [Added by Claude under the guidance
    # of Michael McClennen: the two have scores in the same class, so both were returned,
    # and a new species in a known subgenus, for example, was reported as ambiguous.]
    
    my %subgenus_of = map { $_->{taxon_name} =~ /^(\S+) [(][^)]+[)]$/ ? ($1 => 1) : () } @matches;
    
    @matches = grep { ! $subgenus_of{$_->{taxon_name}} } @matches if %subgenus_of;
    
    # Then compute the match class of the best score and then return only those
    # matches in the same class.
    
    if ( @matches )
    {
	my $best_class = int($matches[0]{score} / 10);
	
	foreach my $match ( @matches )
	{
	    push @best_class, $match->{taxon_no} if int($match->{score} / 10) >= $best_class;
	}
	
	return @best_class if @best_class;
    }
    
    # Otherwise, return nothing.
    
    return ();
}


# matchExactName ( dbh, debug_out, genus_name, subgenus_name, ... )
#
# Return a list of taxon numbers matching the specified name components from an
# occurrence or reidentification. Make the most complete exact match we can. In other
# words, if a subspecies is specified and we can find the exact name, return it.
# Otherwise, try to match at the species level. If that doesn't work, try to match at
# the subgenus or genus level.
#
# This subroutine is intended for matching new names, i.e. names with a modifier of 'n.
# gen.', 'n. sp.', etc.

sub matchExactName { 
    
    my ($dbh, $debug_out, $genus_name, $subgenus_name, $species_name, $subspecies_name) = @_;
    
    my ($sql, $result, @names, $cumulative);
    
    return () unless $genus_name;
    
    # Put together the most complete name that we can, and keep a list of the
    # intermediate names.
    
    $cumulative = $genus_name;
    push @names, $genus_name;
    
    if ( $subgenus_name )
    {
	$cumulative .= " ($subgenus_name)";
	push @names, $cumulative;
    }
    
    if ( $species_name )
    {
	$cumulative .= " $species_name";
	push @names, $cumulative;
    }
    
    if ( $subspecies_name )
    {
	$cumulative .= " $subspecies_name";
	push @names, $cumulative;
    }
    
    # Query for any of the names we have constructed.
    
    my $name_string = join(',', map { $dbh->quote($_) } @names);
    
    $sql = "SELECT taxon_no, orig_no, taxon_name, taxon_rank FROM $TABLE{AUTHORITY_DATA}
		WHERE taxon_name in ($name_string)";
    
    $debug_out->debug_line("$sql\n") if $debug_out;
    
    $result = $dbh->selectall_arrayref($sql, { Slice => {} });
    
    # Sort the names in order by rank. Lower ranking names come first, as they are more
    # specific. Then return all of the taxon_nos that have the lowest rank. There will
    # typically be just one, unless there are homonyms entered into the database.
    
    my @matches;
    
    if ( @$result )
    {
	@$result = sort { $TAXON_RANK{$a->{taxon_rank}} <=> $TAXON_RANK{$b->{taxon_rank}} } @$result;
	
	my $best_rank = $result->[0]{taxon_rank};
	
	foreach my $r ( @$result )
	{
	    push @matches, $r->{taxon_no} if $r->{taxon_rank} eq $best_rank;
	}
    }
    
    return @matches;
}


# findParentTaxon ( dbh, debug_out, base_no, parent_name )
# 
# Given the number of a base taxon, return the taxon number of the
# specified parent name, if it is within three levels of the base taxon.

sub findParentTaxon {

    my ($dbh, $debug_out, $base_no, $parent_name) = @_;
    
    my $sql = "SELECT t2.name as name2, t2.spelling_no as tno2,
		      t3.name as name3, t3.spelling_no as tno3,
		      t4.name as name4, t4.spelling_no as tno4
		FROM $TABLE{AUTHORITY_DATA} as base join $TABLE{TAXON_TREES} as t1 using (orig_no)
		left join $TABLE{TAXON_TREES} as t2 on t2.orig_no = t1.immpar_no
		left join $TABLE{TAXON_TREES} as t3 on t3.orig_no = t2.immpar_no
		left join $TABLE{TAXON_TREES} as t4 on t4.orig_no = t3.immpar_no
		WHERE base.taxon_no = '$base_no'";
    
    $debug_out->debug_line("$sql\n") if $debug_out;
    
    my ($name2, $tno2, $name3, $tno3, $name4, $tno4) = $dbh->selectrow_array($sql);
    
    if ( $name2 eq $parent_name )
    {
	return $tno2;
    }
    
    elsif ( $name3 eq $parent_name )
    {
	return $tno3;
    }
    
    elsif ( $name4 eq $parent_name )
    {
	return $tno4;
    }
    
    else
    {
	return;
    }
}


# matchOrigName ( dbh, genus_name, subgenus_name, species_name, subspecies_name )
# 
# Return a list of distinct orig_nos exactly matching the specified name components from an
# occurrence or reidentification.

sub matchOrigName {

    my ($dbh, $debug_out, $genus_name, $subgenus_name, $species_name, $subspecies_name) = @_;
    
    my ($sql, $result);
    
    return () unless $genus_name;
    
    # Query for a match. Look for duplicate names with the same orig_no, because we only
    # want to return one of them.
    
    my $latin_name = $genus_name;
    $latin_name .= " ($subgenus_name)" if $subgenus_name;
    $latin_name .= " $species_name" if $species_name;
    $latin_name .= " $subspecies_name" if $subspecies_name;
    
    my $qname = $dbh->quote($latin_name);
	
    $sql = "SELECT distinct orig_no FROM $TABLE{AUTHORITY_DATA} WHERE taxon_name = $qname";
    
    $debug_out->debug_line("$sql\n") if $debug_out;
    
    $result = $dbh->selectall_arrayref($sql, { Slice => {} });

    # [Changed by Claude under the guidance of Michael McClennen: the orig_no values are
    # returned, as described above. The rows were returned.]
    
    return map { $_->{orig_no} } @$result;
}


# splitTaxonName ( taxon_name )
#
# Split the specified name into genus, subgenus, species, and subspecies components.
# Return this list of four strings. All of them will be defined, and at least the first
# will be nonempty unless the entire name is empty.
#
# [Changed by Claude under the guidance of Michael McClennen: the components are always
# defined, as described above; missing ones were undefined in the first case. The second
# pattern has the whitespace before the subspecies, so a name with a subspecies can be
# split by it.]

sub splitTaxonName {

    my ($name) = @_;
    
    # Try for a strict match first.
    
    if ( $name && $name =~ / ^ \s* ([A-Z][a-z]+) (?: \s+ [(]([A-Z][a-z]+)[)] )?
			     (?: \s+ ([a-z.]+) )? (?: \s+ ([a-z.]+) )? \s* $ /xs )
    {
        return ($1, $2 // '', $3 // '', $4 // '');
    }
    
    # If that didn't work, try for a looser match, ignoring capitalization and allowing
    # the wildcard symbols % and _. Give the result the proper capitalization.
    
    elsif ( $name && $name =~ / ^ ([a-z%_]+) (?: \s+ [(]([a-z%_]+)[)] )?
				(?: \s+ ([a-z%_.]+) )? (?: \s+ ([a-z%_.]+) )? $ /xsi )
    {
	return (ucfirst(lc($1)), ucfirst(lc($2)), lc($3), lc($4));
    }
    
    return ("", "", "", "");
}


# computeTaxonMatch ( occ_genus, occ_subgenus, occ_species, occ_subspecies,
#		      taxon_genus, taxon_subgenus, taxon_species, taxon_subspecies )
# 
# This function takes two taxonomic names -- one from the occurrences/reids table and
# one from the authorities table -- both broken down into genus, subgenus, species, and
# subspecies. It compares how closely the two match up. The higher the number, the
# better the score. The scores fall into four classes:
# 
#   40           = exact match
# < 40 but >= 30 = subspecies level match
# < 30 but >= 20 = species level match
# < 20 but >= 10 = genus/subgenus level match
# 0 = no match

sub computeTaxonMatch {
    
    my ($occ_g, $occ_sg, $occ_sp, $occ_ssp,
	$taxon_g, $taxon_sg, $taxon_sp, $taxon_ssp) = @_;

    return 0 if $occ_g eq '' || $taxon_g eq '';
    
    if ( $taxon_ssp )
    {
        if ( $occ_g eq $taxon_g && $occ_sg eq $taxon_sg && 
	     $occ_sp eq $taxon_sp && $occ_ssp eq $taxon_ssp )
	{
            return 40; # Exact match
        }
	
	elsif ( $occ_g eq $taxon_g && $occ_sp && $occ_sp eq $taxon_sp &&
	        $occ_ssp && $occ_ssp eq $taxon_ssp )
	{
            return 38; # Genus and species and subspecies match, next best
        }
	
	elsif ( $occ_g eq $taxon_sg && $occ_sp && $occ_sp eq $taxon_sp &&
		$occ_ssp && $occ_ssp eq $taxon_ssp )
	{
            return 37; # The authorities subgenus being used a genus
        }
	
	elsif ( $occ_sg eq $taxon_g && $occ_sp && $occ_sp eq $taxon_sp &&
	        $occ_ssp && $occ_ssp eq $taxon_ssp )
	{
            return 36; # The authorities genus being used as a subgenus
        }
	
	elsif ( $occ_sg && $taxon_sg && $occ_sg eq $taxon_sg && 
		$occ_sp && $occ_sp eq $taxon_sp &&
	        $occ_ssp && $occ_ssp eq $taxon_ssp )
	{
            return 35; # Genus don't match, but subgenus/species/subspecies does, pretty weak
        }
    }
    
    elsif ( $taxon_sp )
    {
        if ( $occ_g eq $taxon_g && $occ_sg eq $taxon_sg && $occ_sp eq $taxon_sp)
	{
            return 30; # Exact match to the species level
        }
	
	elsif ( $occ_g eq $taxon_g && $occ_sp && $occ_sp eq $taxon_sp )
	{
            return 28; # Genus and species match, next best thing
        }
	
	elsif ( $occ_g eq $taxon_sg && $occ_sp && $occ_sp eq $taxon_sp )
	{
            return 27; # The authorities subgenus being used a genus
        }
	
	elsif ( $occ_sg eq $taxon_g && $occ_sp && $occ_sp eq $taxon_sp )
	{
            return 26; # The authorities genus being used as a subgenus
        }
	
	elsif ( $occ_sg && $taxon_sg && $occ_sg eq $taxon_sg && 
		$occ_sp && $occ_sp eq $taxon_sp)
	{
            return 25; # Genus don't match, but subgenus/species does, pretty weak
        }
    }
    
    elsif ( $taxon_sg )
    {
        if ( $occ_g eq $taxon_g && $occ_sg eq $taxon_sg )
	{
            return 19; # Genus and subgenus match
        }
	
	elsif ( $occ_g eq $taxon_sg )
	{
            return 17; # The authorities subgenus being used a genus
        }
	
	elsif ( $occ_sg eq $taxon_g )
	{
            return 16; # The authorities genus being used as a subgenus
        }
	
	elsif ( $occ_sg eq $taxon_sg )
	{
            return 14; # Subgenera match up but genera don't, very junky
        }
    }
    
    else
    {
        if ( $occ_g eq $taxon_g )
	{
            return 18; # Genus matches at least
        }
	
	elsif ( $occ_sg eq $taxon_g )
	{
            return 15; # The authorities genus being used as a subgenus
        }
    }
    
    return 0; # no match
}


# hashIdentification ( identified_name, identified_no )
#
# Compute a hash value from the specified name and taxon number. This is intended to be
# returned to the client by the operation that checks occurrence identifications, and
# then included by the client when occurrences are submitted for entry. This allows the
# occurrence entry code to easily verify that the name has already been checked for
# validity and that the submitted taxon number is a proper match for it.

sub hashIdentification {

    my ($identified_name, $identified_no) = @_;

    # [Changed by Claude under the guidance of Michael McClennen: the name is padded with
    # null bytes to a multiple of four bytes. The checksum adds up the name four bytes at
    # a time and ignores any that are left over, so names that differed only in their last
    # one to three bytes got the same value. Names whose length is already a multiple of
    # four get the same value as before.]
    
    my $padded = $identified_name . ("\0" x ((4 - length($identified_name) % 4) % 4));
    
    return (unpack("%32L*", $padded) + $identified_no) % $HASH_MODULUS;
}

1;
