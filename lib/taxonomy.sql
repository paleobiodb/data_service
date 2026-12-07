-- 
-- Stored procedures for the Paleobiology Database main api
--

-- compute_attr ( last1, last2, others )
-- 
-- Compute an attribution string using the specified last names.

DELIMITER //

CREATE OR REPLACE FUNCTION compute_attr (last1 varchar(80), last2 varchar(80), others varchar(80))
    RETURNS varchar(80) DETERMINISTIC SQL SECURITY INVOKER
    BEGIN
        DECLARE attr varchar(80);
        
        IF binary(last1) REGEXP ' Jr| III| II' THEN
            SET last1 = REPLACE(last1, ' Jr', '');
            SET last1 = REPLACE(last1, ' III', '');
            SET last1 = REPLACE(last1, ' II', '');
        END IF;
        
        SET last1 = TRIM(trailing ',' from TRIM(trailing '.' from last1));
        
        IF binary(last2) REGEXP ' Jr| III| II' THEN
            SET last2 = REPLACE(last2, ' Jr', '');
            SET last2 = REPLACE(last2, ' III', '');
            SET last2 = REPLACE(last2, ' II', '');
        END IF;
        
        SET last2 = TRIM(trailing ',' from TRIM(trailing '.' from last2));
        
        IF (others <> '' OR last2 LIKE '\%et al%') THEN
            RETURN CONCAT(last1, ' et al.');
        ELSEIF last2 <> '' THEN
            RETURN CONCAT(last1, ' and ', last2);
        ELSE
            RETURN last1;
        END IF;
    END //


-- [Changed by Claude under the guidance of Michael McClennen: the procedures
-- compute_ancestry and compute_ancestry_2 and the table ancestry_scratch are removed.
-- Taxonomy.pm now computes ancestry with recursive queries.]

DELIMITER ;



