package bigdata.classes;

import com.google.gson.annotations.SerializedName;

public class CrimeEvent {
    @SerializedName("id")
    public String id;
    @SerializedName("case_number")
    public String caseNumber;
    @SerializedName("date")
    public String date;
    @SerializedName("block")
    public String block;
    @SerializedName("iucr")
    public String iucr;
    @SerializedName("primary_type")
    public String primaryType;
    @SerializedName("description")
    public String description;
    @SerializedName("location_description")
    public String locationDescription;
    @SerializedName("arrest")
    public String arrest;
    @SerializedName("domestic")
    public String domestic;
    @SerializedName("beat")
    public String beat;
    @SerializedName("district")
    public String district;
    @SerializedName("ward")
    public String ward;
    @SerializedName("community_area")
    public String communityArea;
    @SerializedName("fbi_code")
    public String fbiCode;
    @SerializedName("x_coordinate")
    public String xCoordinate;
    @SerializedName("y_coordinate")
    public String yCoordinate;
    @SerializedName("year")
    public String year;
    @SerializedName("updated_on")
    public String updatedOn;
    @SerializedName("latitude")
    public String latitude;
    @SerializedName("longitude")
    public String longitude;
    @SerializedName("location")
    public String location;

    public CrimeEvent() {}

    public String getPrimaryType() { return primaryType; }
    public String getDate() { return date; }
    public String getXCoordinate() { return xCoordinate; }
    public Object getArrest() { return this.arrest; }
    public Object getDomestic() { return this.domestic; }
    public Object getDistrict() { return this.district; }
    public Object getWard() { return this.ward; }
    public Object getCommunityArea() { return this.communityArea; }
    public Object getBeat() { return this.beat; }

}
