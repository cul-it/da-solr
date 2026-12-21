package edu.cornell.library.integration.metadata.generator;

import static edu.cornell.library.integration.utilities.CharacterSetUtils.isCJK;
import static edu.cornell.library.integration.utilities.FilingNormalization.getFilingForm;
import static edu.cornell.library.integration.utilities.IndexingUtilities.removeTrailingPunctuation;

import java.io.IOException;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import edu.cornell.library.integration.marc.DataField;
import edu.cornell.library.integration.marc.DataFieldSet;
import edu.cornell.library.integration.marc.MarcRecord;
import edu.cornell.library.integration.marc.Subfield;
import edu.cornell.library.integration.metadata.support.AuthorityData;
import edu.cornell.library.integration.metadata.support.HeadingCategory;
import edu.cornell.library.integration.metadata.support.HeadingType;
import edu.cornell.library.integration.metadata.support.ReplacementHeadings;
import edu.cornell.library.integration.metadata.support.ReplacementHeadings.ReplaceHead;
import edu.cornell.library.integration.metadata.support.ReplacementHeadings.ReplaceResults;
import edu.cornell.library.integration.utilities.Config;
import edu.cornell.library.integration.utilities.FieldValues;
import edu.cornell.library.integration.utilities.SolrFields;

/**
 * process subject field values into display, facet, search, and browse/filing fields
 *
 */
public class Subject implements SolrFieldGenerator {

	private static ObjectMapper mapper = new ObjectMapper();
	private static List<String> unwantedFacetValues = Arrays.asList("Electronic books");

	@Override
	public String getVersion() { return "2.12"; }

	@Override
	public List<String> getHandledFields() {
		return Arrays.asList("600","610","611","630","648","650","651","653","654","655","656","657","658",
				"662","690","691","692","693","694","695","696","697","698","699");
	}

	@Override
	public boolean providesHeadingBrowseData() { return true; }

	@Override
	// This field generator uses currently untracked authority data, so should be regenerated more often.
	public Duration resultsShelfLife() { return Duration.ofDays(14); }

	@Override
	public SolrFields generateSolrFields( MarcRecord rec, Config config ) throws SQLException, IOException {
		boolean recordHasFAST = false;
		boolean recordHasLCSH = false;
		boolean recordHasLCSH65x = false;
		final Collection<Heading> taggedFields = new LinkedHashSet<>();
		final Collection<String> subjectDisplay = new LinkedHashSet<>();
		final Collection<String> subjectJson = new LinkedHashSet<>();
		final Collection<String> keywordDisplay = new LinkedHashSet<>();
		final Set<String> identifiedVocabs = new TreeSet<>();
		final Set<String> authorityAltForms = new TreeSet<>();
		final Set<String> authorityAltFormsCJK = new TreeSet<>();

		Collection<DataFieldSet> sets = rec.matchAndSortDataFields();

		SolrFields sfs = new SolrFields();
		for( DataFieldSet fs: sets ) {

			// For the purposes of id'ing vocabulary, the Roman (last) field is most reliable, so we'll examine that.
			final Heading h = new Heading();
			final DataField f = fs.getFields().get(fs.getFields().size()-1);
			switch (f.ind2) {
			case '0':
				if ( ! f.mainTag.equals("653")) {
					h.vocab = HeadingVocab.LC;
					recordHasLCSH = true;
				}
				break;
			case '1':
				h.vocab = HeadingVocab.LCJSH;
				break;
			case '2':
				h.vocab = HeadingVocab.MESH;
				break;
			case '3':
				h.vocab = HeadingVocab.AGROVOC;
				break;
			case '6':
				h.vocab = HeadingVocab.OTHER;
				break;
			case '7':
				for ( final Subfield sf : f.subfields )
					if (sf.code.equals('2')) {
						String vocab = sf.value.toLowerCase();
						identifiedVocabs.add(vocab);
						if (vocab.contains("/")) {
							sfs.add("qualified_vocab_facet", vocab);
							vocab = vocab.substring(0, vocab.indexOf('/'));
						}
						switch (vocab) {
						case "fast":
							recordHasFAST = true;
							h.vocab = HeadingVocab.FAST;
							break;
						case "lcgft":    h.vocab = HeadingVocab.LCGFT;    break;
						case "lcsh":     h.vocab = HeadingVocab.LC;       break;
						case "aat":      h.vocab = HeadingVocab.AAT;      break;
						case "agrovoc":  h.vocab = HeadingVocab.AGROVOC;  break;
						case "homoit":   h.vocab = HeadingVocab.HOMOIT;   break;
						case "rbmscv":   h.vocab = HeadingVocab.RBMSCV;   break;
						case "zst":      h.vocab = HeadingVocab.ZST;      break;
						case "vgmsgg":   h.vocab = HeadingVocab.VGMSGG;   break;
						case "vgmsng":   h.vocab = HeadingVocab.VGMSNG;   break;
						case "olacvggt": h.vocab = HeadingVocab.OLACVGGT; break;
						case "local":    h.vocab = HeadingVocab.LOCAL;    break;
						case "ingest":   h.vocab = HeadingVocab.INGEST;   break;
						default: h.vocab = HeadingVocab.OTHER;
						}
					}
				break;
			}
			h.fs = fs;
			taggedFields.add(h);
			identifiedVocabs.add(h.vocab.toString());
		}
		for( final Heading h : taggedFields) {
			final Set<String> values880_breadcrumbed = new LinkedHashSet<>();
			final Set<String> valuesMain_breadcrumbed = new LinkedHashSet<>();
			final List<BrowseValue> valuesPrivateBrowse = new ArrayList<>();
			final List<BrowseValue> valuesPublicBrowse = new ArrayList<>();
			final Map<HeadingType,String> values_auth_browse = new HashMap<>();
			final Set<String> valuesMain_json = new LinkedHashSet<>();
			final Set<String> values880_json = new LinkedHashSet<>();
			final Set<String> values_dashed = new LinkedHashSet<>();
			HeadingType ht = HeadingType.GENHEAD; //default

			String main_fields = null, dashed_fields = "", facet_type = "topic";
			FieldValues vals = null;
			for (final DataField f: h.fs.getFields()) {

				boolean is880 = f.tag.equals("880");

				switch (f.mainTag) {
				case "600":
					vals = FieldValues.getFieldValuesForNameAndOrTitleField(f,"abcdq;tklnpmors");
					ht = (vals.category.equals(HeadingCategory.AUTHOR)) ?
							HeadingType.PERSNAME : HeadingType.WORK;
					dashed_fields = "vxyz";
					break;
				case "610":
					vals = FieldValues.getFieldValuesForNameAndOrTitleField(f,"abcd;tklnpmors");
					ht = (vals.category.equals(HeadingCategory.AUTHOR)) ?
							HeadingType.CORPNAME : HeadingType.WORK;
					dashed_fields = "vxyz";
					break;
				case "611":
					vals = FieldValues.getFieldValuesForNameAndOrTitleField(f,"abcden;tklpmors");
					ht = (vals.category.equals(HeadingCategory.AUTHOR)) ?
							HeadingType.EVENT : HeadingType.WORK;
					dashed_fields = "vxyz";
					break;
				case "630":
					main_fields = "adfghklmnoprst";
					dashed_fields = "vxyz";
					ht = HeadingType.WORK;
					break;
				case "648":
					main_fields = "a";
					dashed_fields = "vxyz";
					facet_type = "era";
					ht = HeadingType.CHRONTERM;
					break;
				case "650":
					main_fields = "abcd";
					dashed_fields = "vxyz";
					ht = HeadingType.TOPIC;
					if (h.vocab.equals(HeadingVocab.LC)) recordHasLCSH65x = true;
					break;
				case "651":
					main_fields = "a";
					dashed_fields = "vxyz";
					facet_type = "geo";
					ht = HeadingType.GEONAME;
					if (h.vocab.equals(HeadingVocab.LC)) recordHasLCSH65x = true;
					break;
				case "653":
					h.is653 = true;
					main_fields = "a";
					h.vocab = HeadingVocab.UNK;
					break;
				case "654":
					main_fields = "abe";
					dashed_fields = "vyz";
					ht = HeadingType.TOPIC;
					break;
				case "655":
					main_fields = "ab"; //655 facet_type over-ridden for FAST facet
					dashed_fields = "vxyz";
					facet_type = "genre";
					ht = HeadingType.GENRE;
					if (h.vocab.equals(HeadingVocab.LC)) recordHasLCSH65x = true;
					break;
				case "656":
					main_fields = "ak";
					dashed_fields = "vxyz";
					break;
				case "657":
					main_fields = "a";
					dashed_fields = "vxyz";
					break;
				case "658":
					main_fields = "abcd";
					break;
				case "662":
					main_fields = "abcdfgh";
					facet_type = "geo";
					ht = HeadingType.GEONAME;
					break;
				case "690":
				case "691":
					main_fields = "abvxyz";
					break;
				case "692":
				case "693":
				case "694":
				case "695":
				case "696":
				case "697":
				case "698":
				case "699":
					main_fields = "a";
					break;
				}
				String primarySubjectTerm = null;
				if (vals != null) {
					final StringBuilder sb = new StringBuilder();
					sb.append(vals.author);
					if (vals.category.equals(HeadingCategory.AUTHORTITLE))
						sb.append(" | ").append(vals.title);
					primarySubjectTerm = sb.toString();
				} else if (main_fields != null) {
					primarySubjectTerm = f.concatenateSpecificSubfields(main_fields);
				}
				if (primarySubjectTerm != null) {
					final List<String> dashed_terms = f.valueListForSpecificSubfields(dashed_fields);
					List<String> allTerms = new ArrayList<>();
					allTerms.add(primarySubjectTerm);
					allTerms.addAll(dashed_terms);
					ReplaceResults replaceData = ReplacementHeadings.checkForHeadingReplacements(allTerms);
					AuthorityData authData = new AuthorityData(config, primarySubjectTerm, ht);
					AuthorityData replaceAuthData = null;
					if (replaceData != null) {
						authData.alternateForms.add(String.join(" > ", allTerms));
						String replacePrimaryTerm = replaceData.afterHeading().get(0);
						if (! replacePrimaryTerm.equals(primarySubjectTerm)) {
							replaceAuthData = new AuthorityData(config, replacePrimaryTerm, ht);
							authData.alternateForms.addAll(replaceAuthData.alternateForms);
						}
						for (ReplaceHead replace : replaceData.appliedReplacements()) {
							sfs.add("subject_overlay_facet", String.join(" > ", replace.beforeForm()));
							sfs.add("subject_overlay_facet", String.join(" > ", replace.afterForm()));
						}
					}
					FacetValsAndAuthData origData = buildHeirarchicalFacetValsAndRetrieveAuthData(
							config, primarySubjectTerm, dashed_terms, ht);
					FacetValsAndAuthData publicData;
					String json ;
					for (AuthorityData auth : origData.authData)
						authData.alternateForms.addAll(auth.alternateForms);
					if (replaceData != null) {

						// look for a secondary set of authority alternate forms for the replacement heading values
						publicData = buildHeirarchicalFacetValsAndRetrieveAuthData(
								config,
								replaceData.afterHeading().get(0),
								replaceData.afterHeading().subList(1,replaceData.afterHeading().size()),
								ht);
						for (AuthorityData auth : publicData.authData)
							authData.alternateForms.addAll(auth.alternateForms);

						// build public subject json from replacement values if relevant
						boolean authorized = (replaceAuthData != null)?replaceAuthData.authorized:authData.authorized;
						json = buildJsonString(
								replaceData.afterHeading().get(0),
								replaceData.afterHeading().subList(1,replaceData.afterHeading().size()),
								authorized,
								publicData,
								ht);
					} else {
						// build public subject json from MARC subject fields if no replacement
						json = buildJsonString(primarySubjectTerm, dashed_terms, authData.authorized, origData, ht);
						publicData = origData;
					}



					// Route all of the CJK alternate forms for a CJK search field
					if (authData.alternateForms != null)
						for (final String altForm : authData.alternateForms) {
							authorityAltForms.add(altForm);
							if (isCJK(altForm))
								authorityAltFormsCJK.add(altForm);
						}

					for (String heading : origData.facetValues)
						valuesPrivateBrowse.add(new BrowseValue(heading, is880));
					for (String heading : publicData.facetValues)
						valuesPublicBrowse.add(new BrowseValue(heading, is880));

					String breadcrumbed = publicData.facetValues.get(publicData.facetValues().size()-1);
					if (is880)
						values880_breadcrumbed.add(breadcrumbed);
					else
						valuesMain_breadcrumbed.add(breadcrumbed);

					if (vals != null && vals.category.equals(HeadingCategory.AUTHORTITLE) && ! is880) {
						HeadingType nameType = (f.mainTag.equals("600")) ? HeadingType.PERSNAME
								: (f.mainTag.equals("610")) ? HeadingType.CORPNAME : HeadingType.EVENT;
						values_auth_browse.put(nameType, removeTrailingPunctuation(vals.author,"."));
					}
					if (h.is653) {
						sfs.add("sixfivethree",primarySubjectTerm);
					}
					if (json != null) {
						if (is880)  values880_json.add(json);
						else valuesMain_json.add(json);
					}

					// tabulate subdivision sequences
					if ( ! is880 )
						for ( int i = 0 ; i < dashed_terms.size(); i++ ) {
							String s = dashed_terms.get(i);
							values_dashed.add(s);
							for ( int j = i + 1 ; j < dashed_terms.size(); j++) {
								s += " > "+dashed_terms.get(j);
								values_dashed.add(s);
							}
						}
				}
			}


			for (final String s: values880_breadcrumbed) {
				final String disp = removeTrailingPunctuation(s,".");
				sfs.add("subject_t",disp);
				if (h.vocab.equals(HeadingVocab.FAST))
					sfs.add("fast_"+facet_type+"_facet",disp);
				if ( h.vocab.equals(HeadingVocab.FAST) && recordHasLCSH ) continue;
				if ( h.vocab.equals(HeadingVocab.UNK) && recordHasLCSH65x ) continue;
				if ( h.vocab.equals(HeadingVocab.OTHER) ) continue;
				if (h.is653) {
					String woCore = disp.replaceAll("\\s?\\(Core\\)$", "");
					if (! keywordDisplay.stream().anyMatch(woCore::equalsIgnoreCase)) keywordDisplay.add(woCore);
				} else {
					if (! subjectDisplay.stream().anyMatch(disp::equalsIgnoreCase)) subjectDisplay.add(disp);
				}
			}
			for (final String s: valuesMain_breadcrumbed) {
				String disp = removeTrailingPunctuation(s,".");
				sfs.add("subject_t",disp);
				if (facet_type.equals("era"))
					disp = normalizeDateRangeSpacing( disp );
				if (h.vocab.equals(HeadingVocab.FAST)
						|| (h.vocab.equals(HeadingVocab.LCGFT) && facet_type.equals("genre")))
					sfs.add("fast_"+facet_type+"_facet",disp);
				if ( h.vocab.equals(HeadingVocab.FAST) && recordHasLCSH ) continue;
				if ( h.vocab.equals(HeadingVocab.UNK) && recordHasLCSH65x ) continue;
				if ( h.vocab.equals(HeadingVocab.OTHER) ) continue;
				if (h.is653) {
					String woCore = disp.replaceAll("\\s?\\(Core\\)$", "");
					if (! keywordDisplay.stream().anyMatch(woCore::equalsIgnoreCase)) keywordDisplay.add(woCore);
				} else {
					if (! subjectDisplay.stream().anyMatch(disp::equalsIgnoreCase)) subjectDisplay.add(disp);
				}
			}
			for (final BrowseValue value: valuesPublicBrowse) {
				if (ht != null) {
					if (( ! ht.abbrev().equals("topic") || ! unwantedFacetValues.contains(value.display) )
							&& ! h.vocab.equals(HeadingVocab.OTHER) )
						sfs.add("subject_"+ht.abbrev()+"_facet",value.display);
					String filing = getFilingForm(value.display);
					if (! h.vocab.equals(HeadingVocab.OTHER))
						sfs.add("subject_"+ht.abbrev()+"_filing",filing);
				}
			}
			for (final BrowseValue value: valuesPrivateBrowse)
				if (ht != null) {
					String canonFiling = getFilingForm(value.display);
					if ( ! value.is880 && ! isCJK(value.display)) {
						String vocab = h.vocab.name().toLowerCase();
						sfs.add("subject_"+ht.abbrev()+"_"+vocab+"_facet", value.display);
						sfs.add("subject_"+ht.abbrev()+"_"+vocab+"_filing",canonFiling);
					}
				}
			for (final String s: values_dashed) {
				if ( isCJK(s) ) continue;
				String vocab = h.vocab.name().toLowerCase();
				sfs.add("subject_sub_"+vocab+"_facet", removeTrailingPunctuation(s,"."));
				sfs.add("subject_sub_"+vocab+"_filing",getFilingForm(s));
			}
			for (final HeadingType parentHt : values_auth_browse.keySet()) {
				String value = values_auth_browse.get(parentHt);
				if (isCJK(value)) continue;
				String vocab = h.vocab.name().toLowerCase();
				sfs.add("subject_"+parentHt.abbrev()+"_"+vocab+"_facet", value);
				sfs.add("subject_"+parentHt.abbrev()+"_"+vocab+"_filing",getFilingForm(value));
			}

			if ( h.vocab.equals(HeadingVocab.FAST) && recordHasLCSH ) continue;
			if ( h.vocab.equals(HeadingVocab.UNK) && recordHasLCSH65x ) continue;
			if ( ! h.is653 && ! h.vocab.equals(HeadingVocab.OTHER) ) {
				for (final String s: values880_json)
					if ( ! subjectJson.stream().anyMatch(s::equalsIgnoreCase)) subjectJson.add( s );
				for (final String s: valuesMain_json)
					if ( ! subjectJson.stream().anyMatch(s::equalsIgnoreCase)) subjectJson.add( s );
			}
		}

		sfs.add( "fast_b", recordHasFAST );

		for (String vocab : identifiedVocabs)
			sfs.add("identified_vocab_facet", vocab);
		for (String json : subjectJson)
			sfs.add("subject_json",json);
		for (String display : subjectDisplay)
			sfs.add("subject_display",display);
		for (String display : keywordDisplay)
			sfs.add("keyword_display",display);
		for (String altForm : authorityAltForms)
			sfs.add("authority_subject_t",altForm);
		for (String altForm : authorityAltFormsCJK)
			sfs.add("authority_subject_t_cjk",altForm);

		return sfs;
	}

	private String buildJsonString(String primaryTerm, List<String> dashedTerms, boolean primaryTermAuthorized,
			FacetValsAndAuthData facetAndAuthData, HeadingType ht) throws JsonProcessingException {
		String disp = removeTrailingPunctuation(primaryTerm,".");
		if (disp.isEmpty() && dashedTerms.isEmpty()) return null;
		final List<Object> json = new ArrayList<>();
		final Map<String,Object> subj1 = new HashMap<>();
		subj1.put("subject", disp);
		subj1.put("type", ht.toString());
		subj1.put("authorized", primaryTermAuthorized);
		json.add(subj1);
		for (int i = 0 ; i < dashedTerms.size() ; i++) {
			final Map<String,Object> subdiv = new HashMap<>();
			subdiv.put("subject", removeTrailingPunctuation(dashedTerms.get(i),"."));
			subdiv.put("authorized", facetAndAuthData.authData.get(i).authorized);
			json.add(subdiv);
		}
		return mapper.writeValueAsString(json);
	}

	private FacetValsAndAuthData buildHeirarchicalFacetValsAndRetrieveAuthData(
			Config config, String primarySubjectTerm, List<String> dashed_terms, HeadingType ht) throws SQLException {
		List<String> facetValues = new ArrayList<>();
		List<AuthorityData> authData = new ArrayList<>();
		String builder = removeTrailingPunctuation(primarySubjectTerm,".").replaceAll("\\s?\\(Core\\)$", "");
		facetValues.add(builder);
		for (String subdivision : dashed_terms) {
			builder += " > " + subdivision;
			builder = removeTrailingPunctuation(builder,".");
			facetValues.add(builder);
			authData.add(new AuthorityData(config, builder, ht));
		}
		return new FacetValsAndAuthData(facetValues, authData);
	}
	private record FacetValsAndAuthData (
			List<String> facetValues,
			List<AuthorityData> authData) {}
	
	private static String normalizeDateRangeSpacing(String disp) {
		Matcher m = dateRangePattern.matcher(disp);
		if (m.matches())
			return m.group(1)+" - "+m.group(2);
		return disp;
	}
	private static Pattern dateRangePattern = Pattern.compile("(\\d+)-(\\d+)");

	private static record BrowseValue(
		String display,
		boolean is880 ){
		BrowseValue( String display, boolean is880 ) {
			this.display = removeTrailingPunctuation(display,".");
			this.is880 = is880;
		}
	}

	private static class Heading {
		public Heading() { }
		HeadingVocab vocab = HeadingVocab.UNK;
		boolean is653 = false;
		DataFieldSet fs = null;
	}
	private enum HeadingVocab { LC, LCJSH, LCGFT, FAST, AAT, AGROVOC, HOMOIT, MESH, ZST, RBMSCV,
		VGMSGG, VGMSNG, OLACVGGT, LOCAL, OTHER, UNK, INGEST; }
}
