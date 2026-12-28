"""Conservative job identity, role and geography normalization."""
import re
from .common import parse_date, public_url, sha

SKILLS = ["Python","SQL","PySpark","Spark","Databricks","Airflow","dbt","Kafka",
          "ETL","AWS","Django","Flask","FastAPI","PostgreSQL","MongoDB","Redis",
          "Docker","Kubernetes","Pandas","NumPy","Delta Lake"]
INDIA = re.compile(r"\b(india|bengaluru|bangalore|hyderabad|mumbai|pune|gurugram|gurgaon|noida|delhi|chennai|kolkata|ahmedabad|kochi|jaipur|indore|chandigarh|trivandrum)\b",re.I)
WORLD = re.compile(r"\b(worldwide|anywhere|globally|global remote)\b",re.I)

def text(value):
    if isinstance(value, list):
        return ", ".join(text(x) for x in value)
    if isinstance(value, dict):
        return str(value.get("name") or value.get("location") or "")
    return str(value or "").strip()

def classify(title):
    t = title.lower()
    if re.search(r"\b(data engineer|data platform|etl developer|data infrastructure|big data engineer|spark engineer)\b",t):
        return "Data engineering"
    if re.search(r"\b(back.?end|python developer|api engineer|backend|server.side)\b",t):
        return "Backend engineering"
    if "analytics engineer" in t or "analytics developer" in t:
        return "Analytics engineering"
    if re.search(r"\b(data analyst|business intelligence analyst|bi analyst)\b",t):
        return "Data analysis"
    if re.search(r"\b(software engineer|software developer|full.?stack|platform engineer|sde)\b",t):
        return "Software engineering"
    return "Other"

def normalize(raw, scope):
    if not isinstance(raw,dict):
        raise ValueError("Non-object posting")
    s = scope["source"]
    description = ""
    published = updated = None
    remote = False
    company = scope.get("company","")
    if s == "greenhouse":
        key,title,location,url = raw.get("id"),raw.get("title"),text(raw.get("location")),raw.get("absolute_url")
        description = text(raw.get("content"))
        updated = parse_date(raw.get("updated_at"))
    elif s == "lever":
        key,title,location,url = raw.get("id"),raw.get("text"),text((raw.get("categories") or {}).get("location")),raw.get("hostedUrl") or raw.get("applyUrl")
        description = text(raw.get("descriptionPlain"))+" "+text(raw.get("description"))
        remote = str(raw.get("workplaceType","")).lower()=="remote"
    elif s == "ashby":
        if raw.get("isListed") is False:
            return None
        key,title,location,url = raw.get("id") or raw.get("jobUrl"),raw.get("title"),text(raw.get("location"))+", "+text(raw.get("secondaryLocations")),raw.get("jobUrl") or raw.get("applyUrl")
        description = text(raw.get("descriptionPlain"))
        # Last published (may be republished), not a guaranteed original listing date.
        published = parse_date(raw.get("publishedAt"))
        remote = str(raw.get("workplaceType","")).lower()=="remote"
    elif s == "himalayas":
        key,title,location,url = raw.get("guid") or raw.get("applicationLink"),raw.get("title"),text(raw.get("locationRestrictions")),raw.get("applicationLink") or raw.get("guid")
        company = text(raw.get("companyName"))
        description = text(raw.get("description"))
        updated = parse_date(raw.get("pubDate"))
        remote = True
        if raw.get("expiryDate") and parse_date(raw["expiryDate"]) and parse_date(raw["expiryDate"]) < scope["fetched_at"]:
            return None
    else:
        raise ValueError("Source not supported")
    url = public_url(url)
    title,company,location = text(title),text(company),text(location).strip(" ,") or "Not specified"
    if not key or not title or not company or not url:
        raise ValueError("Missing posting identity, title, company or URL")
    role = classify(title)
    is_remote = remote or "remote" in location.lower()
    if INDIA.search(location):
        eligibility = "Remote India" if is_remote else "India"
    elif is_remote and WORLD.search(location):
        eligibility = "Remote India"
    elif is_remote or location == "Not specified" or re.search(r"relocation (assistance|support)|visa sponsorship", description, re.I):
        eligibility = "Review"
    else:
        eligibility = "Outside India"
    skills = [x for x in SKILLS if re.search(r"(?<!\w)"+re.escape(x)+r"(?!\w)",title+" "+description,re.I)]
    score = min(100, (35 if role in ("Data engineering","Backend engineering") else 15 if role!="Other" else 0)+5*len(skills)+(15 if eligibility!="Review" else 0))
    return {"listing_id":sha(scope["scope"],str(key)),"job_id":sha(url),"scope":scope["scope"],
            "source":s,"title":title[:500],"company":company[:250],"location":location[:500],
            "url":url,"role":role,"eligibility":eligibility,"published_at":published,
            "updated_at":updated,"skills":skills,"score":score,"seen_at":scope["fetched_at"]}
