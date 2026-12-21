package edu.cornell.library.integration.metadata.generator;

import static org.junit.Assert.assertEquals;

import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.Before;
import org.junit.Test;

import edu.cornell.library.integration.marc.DataField;
import edu.cornell.library.integration.marc.MarcRecord;
import edu.cornell.library.integration.metadata.support.SupportReferenceData;

public class SimpleProcTest {

	SolrFieldGenerator gen = new SimpleProc();

	@Before
	public void before() throws IOException {
		SupportReferenceData.initializeInstanceNoteTypes("example_reference_data/instance-note-types.json");
		SupportReferenceData.initializeIdentifierTypes("example_reference_data/identifier-types.json");
		SupportReferenceData.initializeAlternativeTitleTypes("example_reference_data/alternative-title-types.json");
	}

	@Test
	public void testNoNotes() throws SQLException, IOException {
		MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
		assertEquals("",this.gen.generateSolrFields(rec, null).toString());
	}

	@Test
	public void test520() throws SQLException, IOException {
		MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
		rec.dataFields.add(new DataField(1,"520",' ',' ',"‡a Here's a 520 note."));
		String expected =
		"summary_display: Here's a 520 note.\n"+
		"notes_t: Here's a 520 note.\n";
		assertEquals(expected,this.gen.generateSolrFields(rec, null).toString());
	}

	@Test
	public void testInstanceSummary() throws SQLException, IOException {
		Map<String,Object> instance = new HashMap<>();
		instance.put("notes", Arrays.asList(
				new HashMap<String,Object>() {{
					put("note","On women workers in the rice and batik industries of Central Java.");
					put("instanceNoteTypeId",SupportReferenceData.instanceNoteTypes.getUuid("Summary"));
					put("staffOnly",false); }} ));
		String expected =
		"summary_display: On women workers in the rice and batik industries of Central Java.\n"+
		"notes_t: On women workers in the rice and batik industries of Central Java.\n";
		assertEquals(expected,this.gen.generateNonMarcSolrFields(instance, null).toString());
	}

	@Test
	public void test581() throws SQLException, IOException {
		MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC); //b9691888
		rec.dataFields.add(new DataField(1,"581",' ',' ',
				"‡a Murmurs of Earth : the Voyager interstellar record /"
				+ " Carl Sagan [and others]. 1st ed. New York : Random House, ©1978. ‡z 9780394410470"));
		String expected =
		"works_about_display: Murmurs of Earth : the Voyager interstellar record /"
		+ " Carl Sagan [and others]. 1st ed. New York : Random House, ©1978. 9780394410470\n" + 
		"notes_t: Murmurs of Earth : the Voyager interstellar record /"
		+ " Carl Sagan [and others]. 1st ed. New York : Random House, ©1978.\n";
		assertEquals(expected,this.gen.generateSolrFields(rec, null).toString());

		rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC); //b2082571
		rec.dataFields.add(new DataField(1,"581",' ',' ',"‡3 Letter ‡a published in WHAT THEY WROTE by Carol Kammen."));
		expected =
		"works_about_display: Letter published in WHAT THEY WROTE by Carol Kammen.\n" + 
		"notes_t: published in WHAT THEY WROTE by Carol Kammen.\n";
		assertEquals(expected,this.gen.generateSolrFields(rec, null).toString());
	}

	@Test
	public void test541() throws SQLException, IOException {
		MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
		rec.dataFields.add(new DataField(1,"541",'1',' ',"‡a Here's a 541 note."));
		String expected = "donor_display: Here's a 541 note.\n";
		assertEquals(expected,this.gen.generateSolrFields(rec, null).toString());
	}

	@Test
	public void testRestricted541() throws SQLException, IOException {
		MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
		rec.dataFields.add(new DataField(1,"541",'0',' ',"‡a Here's a restricted 541 note."));
		assertEquals("",this.gen.generateSolrFields(rec, null).toString());
	}

	@Test
	public void test300() throws SQLException, IOException {
		MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
		rec.dataFields.add(new DataField(1,"300",' ',' ',"‡a Here's a 300 note."));
		String expected =
		"description_display: Here's a 300 note.\n"+
		"notes_t: Here's a 300 note.\n";
		assertEquals(expected,this.gen.generateSolrFields(rec, null).toString());
		rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
		rec.dataFields.add(new DataField(1,"300",' ',' ',"‡a 178 p. : ‡b ill. (some col.) ; ‡c 24 cm + ‡e 1 CD-ROM."));
		expected =
		"description_display: 178 p. : ill. (some col.) ; 24 cm + 1 CD-ROM.\n" + 
		"notes_t: 178 p. : ill. (some col.) ; 24 cm + 1 CD-ROM.\n" + 
		"f300e_b: true\n";
		assertEquals(expected,this.gen.generateSolrFields(rec, null).toString());
	}

	@Test
	public void testInstanceDescription() throws SQLException, IOException {
		Map<String,Object> instance = new HashMap<>();
		instance.put("physicalDescriptions", Arrays.asList("xix, 137 pages : illustrations ; 21 cm",""));
		String expected = 
		"description_display: xix, 137 pages : illustrations ; 21 cm\n"+
		"notes_t: xix, 137 pages : illustrations ; 21 cm\n";
		assertEquals(expected,this.gen.generateNonMarcSolrFields(instance, null).toString());
	}

	@Test
	public void testLccn() throws SQLException, IOException {
		MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
		rec.dataFields.add(new DataField(1,"010",' ',' ',"‡a 2015231566"));
		String expected =
		"lc_controlnum_display: 2015231566\n"+
		"lc_controlnum_s: 2015231566\n";
		assertEquals(expected,this.gen.generateSolrFields(rec, null).toString());
	}

	@Test
	public void testInstanceLccn() throws SQLException, IOException {
		Map<String,Object> instance = new HashMap<>();
		instance.put("identifiers", Arrays.asList(
				new HashMap<String,Object>() {{
					put("value","2021-347676");
					put("identifierTypeId",SupportReferenceData.identifierTypes.getUuid("LCCN"));  }} ));
		String expected =
		"lc_controlnum_display: 2021-347676\n"+
		"lc_controlnum_s: 2021-347676\n";
		assertEquals(expected,this.gen.generateNonMarcSolrFields(instance, null).toString());
	}

	@Test
	public void testEdition() throws SQLException, IOException {
		MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
		rec.dataFields.add(new DataField(1,"250",' ',' ',"‡a First edition."));
		String expected = 
		"edition_display: First edition.\n"+
		"notes_t: First edition.\n";
		assertEquals(expected,this.gen.generateSolrFields(rec, null).toString());
	}

	@Test
	public void testInstanceEdition() throws SQLException, IOException {
		Map<String,Object> instance = new HashMap<>();
		instance.put("editions", Arrays.asList("Edisi pertama",""));
		String expected = 
		"edition_display: Edisi pertama\n"+
		"notes_t: Edisi pertama\n";
		assertEquals(expected,this.gen.generateNonMarcSolrFields(instance, null).toString());
	}

	@Test
	public void testVariousOtherTitles() throws SQLException, IOException { //117081
		MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
		rec.dataFields.add(new DataField(1,"210",'0',' ',"‡a J.S. Afr. Vet. Assoc."));
		rec.dataFields.add(new DataField(2,"210",'1','0',"‡a J S Afr Vet Assoc ‡2 dnlm"));
		rec.dataFields.add(new DataField(3,"222",' ','0',"‡a Journal of the South African Veterinary Association"));
		rec.dataFields.add(new DataField(4,"246",'3','1',"‡a Tydskrif van die Suid-Afrikaanse Veterinêre Vereniging"));
		rec.dataFields.add(new DataField(5,"246",'1',' ',"‡a South African Veterinary Association journal"));
		String expected =
		"title_addl_t: J.S. Afr. Vet. Assoc.\n"+
		"title_addl_t: J S Afr Vet Assoc\n"+
		"title_addl_t: Journal of the South African Veterinary Association\n"+
		"title_addl_t: Journal of the South African Veterinary Association\n"+
		"title_other_display: Tydskrif van die Suid-Afrikaanse Veterinêre Vereniging\n"+
		"title_addl_t: Tydskrif van die Suid-Afrikaanse Veterinêre Vereniging\n"+
		"title_other_display: South African Veterinary Association journal\n"+
		"title_addl_t: South African Veterinary Association journal\n";
		assertEquals(expected,this.gen.generateSolrFields(rec, null).toString());
	}

	@Test
	public void testInstanceOtherTitles() throws IOException {
		Map<String,Object> instance = new HashMap<>();
		instance.put("alternativeTitles", Arrays.asList(
				new HashMap<String,Object>() {{
					put("alternativeTitle","PTFOMS accomplishment report");
					put("alternativeTitleTypeId",SupportReferenceData.alternativeTitleTypes.getUuid("Cover title"));}},
				new HashMap<String,Object>() {{
					put("alternativeTitle","Presidential Task Force on Media Security accomplishment report");
					put("alternativeTitleTypeId",
							SupportReferenceData.alternativeTitleTypes.getUuid("Distinctive title"));}}
				));
		String expected =
		"title_other_display: PTFOMS accomplishment report\n"+
		"title_addl_t: PTFOMS accomplishment report\n"+
		"title_other_display: Presidential Task Force on Media Security accomplishment report\n"+
		"title_addl_t: Presidential Task Force on Media Security accomplishment report\n";
		assertEquals(expected,this.gen.generateNonMarcSolrFields(instance, null).toString());

		instance = new HashMap<>();
		instance.put("alternativeTitles", Arrays.asList(
				new HashMap<String,Object>() {{
					put("alternativeTitle","V tribune (Denpasar)");
					put("alternativeTitleTypeId",SupportReferenceData.alternativeTitleTypes.getUuid("Uniform title"));}},
				new HashMap<String,Object>() {{
					put("alternativeTitle","Jurnal seni budaya");
					put("alternativeTitleTypeId",SupportReferenceData.alternativeTitleTypes.getUuid("Other title"));}},
				new HashMap<String,Object>() {{
					put("alternativeTitle","Jurnal seni budaya V tribune");
					put("alternativeTitleTypeId",SupportReferenceData.alternativeTitleTypes.getUuid("Other title"));}}
				));
		expected =
		"title_other_display: Jurnal seni budaya\n"+
		"title_addl_t: Jurnal seni budaya\n"+
		"title_other_display: Jurnal seni budaya V tribune\n"+
		"title_addl_t: Jurnal seni budaya V tribune\n";
		assertEquals(expected,this.gen.generateNonMarcSolrFields(instance, null).toString());
	}

	@Test
	public void test222LeadingArticle() throws SQLException, IOException { //117081
		MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
		rec.dataFields.add(new DataField(1,"222",'0','3',"‡a La Rassegna della letteratura italiana"));
		String expected =
		"title_addl_t: La Rassegna della letteratura italiana\n"+
		"title_addl_t: Rassegna della letteratura italiana\n";
//		System.out.println(gen.generateSolrFields(rec, null).toString());
		assertEquals(expected,this.gen.generateSolrFields(rec, null).toString());
	}

	@Test
	public void testTwoNotes() throws SQLException, IOException {
		MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
		rec.dataFields.add(new DataField(1,"500",' ',' ',"‡a Here's the first note."));
		rec.dataFields.add(new DataField(2,"500",' ',' ',"‡a Here's the second note."));
		String expected =
		"notes_display: Here's the first note.\n"+
		"notes_t: Here's the first note.\n"+
		"notes_display: Here's the second note.\n"+
		"notes_t: Here's the second note.\n";
		assertEquals(expected,this.gen.generateSolrFields(rec, null).toString());
	}

	@Test
	public void testNonRomanNote() throws SQLException, IOException {
		MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
		rec.dataFields.add(new DataField(1,1,"500",' ',' ',"‡6 880-01 ‡a Here's the main note.", false));
		rec.dataFields.add(new DataField(2,1,"500",' ',' ',
				"‡6 500-01/$1 ‡a Here's the non-Roman version of the note.", true));
		String expected =
		"notes_display: Here's the non-Roman version of the note.\n"+
		"notes_t_cjk: Here's the non-Roman version of the note.\n"+
		"notes_display: Here's the main note.\n"+
		"notes_t: Here's the main note.\n";
		assertEquals(expected,this.gen.generateSolrFields(rec, null).toString());
	}

	@Test
	public void testComplex() throws SQLException, IOException {
		MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
		rec.dataFields.add(new DataField(1,"500",' ',' ',"‡a Here's the first note."));
		rec.dataFields.add(new DataField(2,1,"500",' ',' ',
				"‡6 880-01 ‡a Here's the second note with non-Roman version.", false));
		rec.dataFields.add(new DataField(3,"500",' ',' ',"‡3 Context note: ‡a Here's the third note."));
		rec.dataFields.add(new DataField(4,1,"500",' ',' ',
				"‡6 500-01/$1 ‡a Here's the non-Roman version of the second note.", true));
		String expected =
		"notes_display: Here's the first note.\n"+
		"notes_t: Here's the first note.\n"+
		"notes_display: Here's the non-Roman version of the second note.\n"+
		"notes_t_cjk: Here's the non-Roman version of the second note.\n"+
		"notes_display: Here's the second note with non-Roman version.\n"+
		"notes_t: Here's the second note with non-Roman version.\n"+
		"notes_display: Context note: Here's the third note.\n"+
		"notes_t: Here's the third note.\n";
		assertEquals(expected,this.gen.generateSolrFields(rec, null).toString());
	}

	@Test
	public void instanceNote() throws IOException {
		Map<String,Object> instance = new HashMap<>();
		instance.put("notes", Arrays.asList(
				new HashMap<String,Object>() {{
					put("note","Publication begin v.1 no.1 (2014); title from cover");
					put("instanceNoteTypeId",SupportReferenceData.instanceNoteTypes.getUuid("General note"));
					put("staffOnly",false); }} ));
		String expected =
		"notes_display: Publication begin v.1 no.1 (2014); title from cover\n"+
		"notes_t: Publication begin v.1 no.1 (2014); title from cover\n";
		assertEquals(expected,this.gen.generateNonMarcSolrFields(instance, null).toString());
	}


	@Test
	public void instanceNoteSuppressed() throws IOException {
		Map<String,Object> instance = new HashMap<>();
		instance.put("notes", Arrays.asList(
				new HashMap<String,Object>() {{
					put("note","Publication begin v.1 no.1 (2014); title from cover");
					put("instanceNoteTypeId",SupportReferenceData.instanceNoteTypes.getUuid("General note"));
					put("staffOnly",true); }} ));
		assertEquals("",gen.generateNonMarcSolrFields(instance, null).toString());
	}

	@Test
	public void twoDonor902Field() throws SQLException, IOException {
		MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
		rec.dataFields.add(new DataField(1,"902",' ',' ',"‡a pfnd ‡b Goodkind ‡b Midland Friends"));
		rec.id = "7461";
		assertEquals(
				"donor_display: Goodkind\n" + 
				"donor_display: Midland Friends\n" +
				"donor_t: pfnd Goodkind Midland Friends\n",
				this.gen.generateSolrFields(rec, null).toString());
	}

	@Test
	public void testAward() throws SQLException, IOException {
		MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
		rec.dataFields.add(new DataField(1,"300",' ',' ',"‡a 66 pages ; ‡c 20 cm"));
		rec.dataFields.add(new DataField(2,"520",' ',' ',"‡a \"The story of Jackself is ..."));
		rec.dataFields.add(new DataField(3,"586",' ',' ',"‡a T. S. Eliot Prize for Poetry, 2016."));
		rec.id = "9909446";
		String expected =
		"description_display: 66 pages ; 20 cm\n" + 
		"notes_t: 66 pages ; 20 cm\n" + 
		"summary_display: \"The story of Jackself is ...\n" + 
		"notes_t: \"The story of Jackself is ...\n" + 
		"awards_display: T. S. Eliot Prize for Poetry, 2016.\n" + 
		"notes_t: T. S. Eliot Prize for Poetry, 2016.\n";
		assertEquals(expected,this.gen.generateSolrFields(rec, null).toString());
	}

	@Test
	public void participantPerformerNotes() throws SQLException, IOException {
		{
			MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
			rec.dataFields.add(new DataField(1,"511",'1',' ',
					"‡a Orson Welles, Joseph Cotten, Agnes Moorehead, Everett Sloane."));
			String expected =
			"cast_display: Orson Welles, Joseph Cotten, Agnes Moorehead, Everett Sloane.\n" + 
			"notes_t: Orson Welles, Joseph Cotten, Agnes Moorehead, Everett Sloane.\n";
			assertEquals(expected,this.gen.generateSolrFields(rec, null).toString());
		}
		{
			MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
			rec.dataFields.add(new DataField(1,"511",'0',' ',
					"‡a Fires of London ; the composer conducting."));
			String expected =
			"notes_display: Fires of London ; the composer conducting.\n" + 
			"notes_t: Fires of London ; the composer conducting.\n";
			assertEquals(expected,this.gen.generateSolrFields(rec, null).toString());
		}
	}

	@Test
	public void conditional773() throws SQLException, IOException {
		{
			MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
			rec.dataFields.add(new DataField(1,"773",'0',' ',"‡t EBSCO Publication Finder ‡d EBSCO ‡o 1861142"));
			assertEquals("notes_t: EBSCO Publication Finder EBSCO 1861142\n",
					this.gen.generateSolrFields(rec, null).toString());
		}
		{
			MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
			rec.dataFields.add(new DataField(1,"773",'0',' ',
					"‡a Morse, Jedidiah, 1761-1826. ‡t American geography. ‡b New ed., rev., cor., and greatly enlarged."
					+ " ‡d London : Printed for John Stockdale, 1794. ‡g [Map 6], facing p. 284. ‡w (OCoLC)51834027"));
			String expected =
			"in_display: Morse, Jedidiah, 1761-1826. American geography. New ed., rev., cor., and greatly enlarged."
			+ " London : Printed for John Stockdale, 1794. [Map 6], facing p. 284. (OCoLC)51834027\n"+
			"notes_t: Morse, Jedidiah, 1761-1826. American geography. New ed., rev., cor., and greatly enlarged."
			+ " London : Printed for John Stockdale, 1794. [Map 6], facing p. 284. (OCoLC)51834027\n";
			assertEquals(expected,this.gen.generateSolrFields(rec, null).toString());
		}
	}

	@Test
	public void issnIncludeCancelledAndIncorrect() throws SQLException, IOException {
		{
			MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
			rec.dataFields.add(new DataField(1,"022",'0',' ',"‡a 1570-1522 "));
			assertEquals("Testing subfield a", "issn_display: 1570-1522\nissn_t: 1570-1522\n",
					this.gen.generateSolrFields(rec, null).toString());
		}

		{
			MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
			rec.dataFields.add(new DataField(1,"022",'0',' ',"‡k 1570-1522 "));
			assertEquals("Testing bad subfield k", "",
					this.gen.generateSolrFields(rec, null).toString());
		}

		List<String> subfields = new ArrayList<>();
		subfields.add("l");
		subfields.add("m");
		subfields.add("y");
		subfields.add("z");
		for (String subfield : subfields) {
			MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
			rec.dataFields.add(new DataField(1,"022",'0',' ',"‡" + subfield + " 1570-1522 "));
			assertEquals("Testing subfield " + subfield, "issn_t: 1570-1522\n",
					this.gen.generateSolrFields(rec, null).toString());
		}
	}


	@Test
	public void instanceIssn() throws SQLException, IOException { //TODO
		Map<String,Object> instance = new HashMap<>();
		instance.put("identifiers", Arrays.asList(
				new HashMap<String,Object>() {{
					put("value","1908-3327");
					put("identifierTypeId",SupportReferenceData.identifierTypes.getUuid("ISSN"));  }} ));
		String expected =
		"issn_display: 1908-3327\n"+
		"issn_t: 1908-3327\n";
		assertEquals(expected,this.gen.generateNonMarcSolrFields(instance, null).toString());
	}

	@Test
	public void testInstanceThesisNote() throws SQLException, IOException {
		Map<String,Object> instance = new HashMap<>();
		instance.put("notes", Arrays.asList(
				new HashMap<String,Object>() {{
					put("note","Doctor of Philosophy - PhD.  University of British Columbia, 2008.");
					put("instanceNoteTypeId",SupportReferenceData.instanceNoteTypes.getUuid("Dissertation note"));
					put("staffOnly",false); }} ));
		String expected =
		"thesis_display: Doctor of Philosophy - PhD.  University of British Columbia, 2008.\n"+
		"notes_t: Doctor of Philosophy - PhD.  University of British Columbia, 2008.\n";
		assertEquals(expected,this.gen.generateNonMarcSolrFields(instance, null).toString());
	}

	@Test
	public void instanceGPOItemNumber() throws IOException {
		Map<String,Object> instance = new HashMap<>();
		instance.put("identifiers", Arrays.asList(
				new HashMap<String,Object>() {{
					put("value","(OCoLC)156993816");
					put("identifierTypeId",SupportReferenceData.identifierTypes.getUuid("OCLC"));  }},
				new HashMap<String,Object>() {{
					put("value","231-B");
					put("identifierTypeId",SupportReferenceData.identifierTypes.getUuid("GPO item number"));  }},
				new HashMap<String,Object>() {{
					put("value","ATHM_Post1930_noCULholdings");
					put("identifierTypeId",SupportReferenceData.identifierTypes.getUuid("Collection ID"));  }}
				));
		String expected = "id_left_chunked: 231-B\n";
		assertEquals(expected,this.gen.generateNonMarcSolrFields(instance, null).toString());
	}

	@Test
	public void bindingNoteCornell() throws SQLException, IOException {
		MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
		rec.id = "1234385";
		rec.dataFields.add(new DataField(1,"563",' ',' ',
				"‡a RMC copy: Faded brown printed wrappers over boards. Tan cloth spine."
				+ " Publisher's advertisements on back cover. ‡5 NIC"));
		// This $5 is telling us that this note is specific to our copy of the book (or one of them)
		String expected =
		"notes_display: RMC copy: Faded brown printed wrappers over boards. Tan cloth spine. "
		+ "Publisher's advertisements on back cover.\n"+
		"notes_t: RMC copy: Faded brown printed wrappers over boards. Tan cloth spine. "
		+ "Publisher's advertisements on back cover.\n";
		assertEquals(expected,this.gen.generateSolrFields(rec, null).toString());
		}

	@Test
	public void bindingNoteNonCornell() throws SQLException, IOException {
		MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
		rec.id = "10316061";
		rec.dataFields.add(new DataField(1,"563",' ',' ',
				"‡a Bound in cardboard covers with hand-drawn cover art and title. ‡5 ICN"));
		// As this note referes to Harvard's copy, it isn't helpful for us to display
		assertEquals("",this.gen.generateSolrFields(rec, null).toString());
	}

	@Test
	public void bindingNoteNoInstitution() throws SQLException, IOException {
		MarcRecord rec = new MarcRecord(MarcRecord.RecordType.BIBLIOGRAPHIC);
		rec.id = "10446342";
		rec.dataFields.add(new DataField(1,"563",' ',' ',
				"‡a Publisher's illustrated dark blue cloth, after a design by Peterson."));
		// With no $5, this note ought to describe the entire edition
		String expected =
		"notes_display: Publisher's illustrated dark blue cloth, after a design by Peterson.\n"+
		"notes_t: Publisher's illustrated dark blue cloth, after a design by Peterson.\n";
		assertEquals(expected,this.gen.generateSolrFields(rec, null).toString());
	}
}
