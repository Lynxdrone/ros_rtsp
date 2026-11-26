#include <string>
#include <stdio.h>
#include <nodelet/nodelet.h>
#include <pluginlib/class_list_macros.h>
#include <gst/gst.h>
#include <gst/app/gstappsrc.h>
#include <gst/rtsp-server/rtsp-server.h>
#include <ros/ros.h>
#include "sensor_msgs/Image.h"
#include <sensor_msgs/image_encodings.h>
#include <image2rtsp.h>


using namespace std;
using namespace image2rtsp;


void Image2RTSPNodelet::onInit() {
    string pipeline, mountpoint, bitrate, caps;
    string pipeline_tail =  " key-int-max=20 ! video/x-h264, profile=baseline ! rtph264pay name=pay0 pt=96 )"; // Gets completed based on rosparams below

    NODELET_DEBUG("Initializing image2rtsp nodelet...");

    if (getenv((char*)"GST_DEBUG") == NULL) {
        // set GST_DEBUG to warning if unset
        putenv((char*)"GST_DEBUG=*:1");
    }

    ros::NodeHandle& nh = getPrivateNodeHandle();

    // Get the parameters from the rosparam server
    XmlRpc::XmlRpcValue streams;
    nh.getParam("streams", streams);
    ROS_ASSERT(streams.getType() == XmlRpc::XmlRpcValue::TypeStruct);
    ROS_DEBUG("Number of RTSP streams: %d", streams.size());
    nh.getParam("port", this->port);

    video_mainloop_start();
    rtsp_server = rtsp_server_create("0.0.0.0",port);

    // Go through and parse each stream
    for(XmlRpc::XmlRpcValue::ValueStruct::const_iterator it = streams.begin(); it != streams.end(); ++it)
    {
        XmlRpc::XmlRpcValue stream = streams[it->first];
        ROS_DEBUG_STREAM("Found stream: " << (std::string)(it->first) << " ==> " << stream);

        // Convert to string for ease of use
        mountpoint = static_cast<std::string>(stream["mountpoint"]);
        bitrate = std::to_string(static_cast<int>(stream["bitrate"]));

        // uvc camera?
        if (stream["type"]=="cam")
        {
            pipeline = "( " + static_cast<std::string>(stream["source"]) + " ! x264enc tune=zerolatency bitrate=" + bitrate + pipeline_tail;

            rtsp_server_add_url(mountpoint.c_str(), pipeline.c_str(), NULL);
        }
        // ROS Image topic?
        else if (stream["type"]=="topic")
        {
            num_of_clients[mountpoint] = 0;
            appsrc[mountpoint] = NULL;
            caps = static_cast<std::string>(stream["caps"]);

            std::string enc_stage=
                    ("! nvv4l2h265enc "
                    "bitrate=" + bitrate + " "
                    "profile=0 "
                    "num-B-Frames=0 "
                    "num-Ref-Frames=1 "
                    "iframeinterval=30 "
                    "idrinterval=30 "
                    "insert-sps-pps=true "
                    "! h265parse "
                    "! rtph265pay name=pay0 pt=96 )");

            pipeline =
                "( appsrc name=imagesrc "
                "do-timestamp=true "
                "is-live=true "
                "format=time "
                "! video/x-raw,format=BGR,width=1280,height=720,framerate=30/1 "
                "! videoconvert "
                "! video/x-raw,format=NV12 "
                "! nvvidconv "
                + enc_stage;

            // Add the pipeline to the rtsp server
            rtsp_server_add_url(mountpoint.c_str(), pipeline.c_str(), (GstElement **)&(appsrc[mountpoint]));

        }else if (stream["type"] == "topic_push"){
            mountpoint = static_cast<std::string>(stream["mountpoint"]); // nom logique, pas une URL RTSP
            std::string source = static_cast<std::string>(stream["source"]);
            std::string dest    = static_cast<std::string>(stream["destination"]); // rtsp://pub:pw@ip:8555/oak

            // Note: pas de "( ... pay0 )" ici, cette convention est propre à
            // gst_rtsp_media_factory_set_launch, pas à gst_parse_launch.
            pipeline =
                "appsrc name=imagesrc do-timestamp=true is-live=true format=time "
                "! video/x-raw,format=BGR,width=1280,height=720,framerate=30/1 "
                "! videoconvert ! video/x-raw,format=NV12 ! nvvidconv "
                "! nvv4l2h264enc bitrate=" + bitrate + " control-rate=1 iframeinterval=30 "
                "insert-sps-pps=true preset-level=1 "
                "! h264parse config-interval=1 "
                "! rtspclientsink location=" + dest + " protocols=udp";

            GstElement *appsrc_elem = nullptr;
            push_pipelines[mountpoint] = pipeline_push_create(pipeline, &appsrc_elem);
            appsrc[mountpoint] = (GstAppSrc*)appsrc_elem;

            // Abonnement permanent : pas de gating par client RTSP connecté,
            // rtspclientsink pousse en continu dès que le pipeline tourne.
            subs[mountpoint] = nh.subscribe<sensor_msgs::Image>(source, 1,
                boost::bind(&Image2RTSPNodelet::imageCallback, this, boost::placeholders::_1, mountpoint));

            NODELET_INFO("Pushing H264 stream to %s", dest.c_str());
        }
        else
        {
            ROS_ERROR("Undefined stream type. Check your stream_setup.yaml file.");
        }
        ROS_INFO("Stream available at rtsp://%s:%s%s", gst_rtsp_server_get_address(rtsp_server), port.c_str(), mountpoint.c_str());
    }
}

GstElement *Image2RTSPNodelet::pipeline_push_create(const std::string &pipeline_str, GstElement **appsrc_out) {
    GError *error = nullptr;
    GstElement *pipeline = gst_parse_launch(pipeline_str.c_str(), &error);

    if (!pipeline) {
        NODELET_ERROR("Failed to create push pipeline: %s",
                      error ? error->message : "unknown error");
        if (error) g_error_free(error);
        return nullptr;
    }

    GstElement *src = gst_bin_get_by_name(GST_BIN(pipeline), "imagesrc");
    if (src) {
        gst_util_set_object_arg(G_OBJECT(src), "format", "time");
        *appsrc_out = src;
    } else {
        NODELET_ERROR("Push pipeline has no element named 'imagesrc'");
    }

    gst_element_set_state(pipeline, GST_STATE_PLAYING);
    return pipeline;
}

/* Modified from https://github.com/ProjectArtemis/gst_video_server/blob/master/src/server_nodelet.cpp */
GstCaps* Image2RTSPNodelet::gst_caps_new_from_image(const sensor_msgs::Image::ConstPtr &msg)
{
    // http://gstreamer.freedesktop.org/data/doc/gstreamer/head/pwg/html/section-types-definitions.html
    static const ros::M_string known_formats = {{
        {sensor_msgs::image_encodings::RGB8, "RGB"},
        {sensor_msgs::image_encodings::RGB16, "RGB16"},
        {sensor_msgs::image_encodings::RGBA8, "RGBA"},
        {sensor_msgs::image_encodings::RGBA16, "RGBA16"},
        {sensor_msgs::image_encodings::BGR8, "BGR"},
        {sensor_msgs::image_encodings::BGR16, "BGR16"},
        {sensor_msgs::image_encodings::BGRA8, "BGRA"},
        {sensor_msgs::image_encodings::BGRA16, "BGRA16"},
        {sensor_msgs::image_encodings::MONO8, "GRAY8"},
        {sensor_msgs::image_encodings::MONO16, "GRAY16_LE"},
    }};

    if (msg->is_bigendian) {
        ROS_ERROR("GST: big endian image format is not supported");
        return nullptr;
    }

    auto format = known_formats.find(msg->encoding);
    if (format == known_formats.end()) {
        ROS_ERROR("GST: image format '%s' unknown", msg->encoding.c_str());
        return nullptr;
    }

    return gst_caps_new_simple("video/x-raw",
            "format", G_TYPE_STRING, format->second.c_str(),
            "width", G_TYPE_INT, msg->width,
            "height", G_TYPE_INT, msg->height,
            "framerate", GST_TYPE_FRACTION, 30, 1,
            nullptr);
}


void Image2RTSPNodelet::imageCallback(const sensor_msgs::Image::ConstPtr& msg, const std::string& topic) {
    GstBuffer *buf;

    GstCaps *caps;
    char *gst_type, *gst_format=(char *)"";
    // g_print("Image encoding: %s\n", msg->encoding.c_str());
        if (appsrc[topic] != NULL) {

        GstCaps *caps = gst_caps_new_from_image(msg);

        if (!caps) {
            ROS_ERROR("Unable to create GStreamer caps for image encoding '%s'",
                    msg->encoding.c_str());
            return;
        }

        // ROS_INFO_STREAM("GStreamer caps: "
        //                 << gst_caps_to_string(caps));

        gst_app_src_set_caps(appsrc[topic], caps);
        gst_caps_unref(caps);

        GstBuffer *buf =
            gst_buffer_new_allocate(nullptr, msg->data.size(), nullptr);

        gst_buffer_fill(
            buf,
            0,
            msg->data.data(),
            msg->data.size()
        );

        GST_BUFFER_FLAG_SET(buf, GST_BUFFER_FLAG_LIVE);

        GstFlowReturn ret =
            gst_app_src_push_buffer(appsrc[topic], buf);

        if (ret != GST_FLOW_OK) {
            ROS_ERROR("gst_app_src_push_buffer failed: %d", ret);
        }
    }
}

void Image2RTSPNodelet::url_connected(string url) {
    std::string mountpoint, source, type;

    NODELET_INFO("Client connected: %s", url.c_str());
    ros::NodeHandle& nh = getPrivateNodeHandle();

    // Get the parameters from the rosparam server
    XmlRpc::XmlRpcValue streams;
    nh.getParam("streams", streams);
    ROS_ASSERT(streams.getType() == XmlRpc::XmlRpcValue::TypeStruct);

    // Go through and parse each stream
    for(XmlRpc::XmlRpcValue::ValueStruct::const_iterator it = streams.begin(); it != streams.end(); ++it)
    {
        XmlRpc::XmlRpcValue stream = streams[it->first];
        type = static_cast<std::string>(stream["type"]);
        mountpoint = static_cast<std::string>(stream["mountpoint"]);
        source = static_cast<std::string>(stream["source"]);

        // Check which stream the client has connected to
        if (type=="topic" && url==mountpoint) {

            if (num_of_clients[url]==0) {
                // Subscribe to the ROS topic
                subs[url] = nh.subscribe<sensor_msgs::Image>(source, 1, boost::bind(&Image2RTSPNodelet::imageCallback, this, boost::placeholders::_1, url));
            }
            num_of_clients[url]++;
        }
    }
}

void Image2RTSPNodelet::url_disconnected(string url) {
    std::string mountpoint;

    NODELET_INFO("Client disconnected: %s", url.c_str());
    ros::NodeHandle& nh = getPrivateNodeHandle();

    // Get the parameters from the rosparam server
    XmlRpc::XmlRpcValue streams;
    nh.getParam("streams", streams);
    ROS_ASSERT(streams.getType() == XmlRpc::XmlRpcValue::TypeStruct);

    // Go through and parse each stream
    for(XmlRpc::XmlRpcValue::ValueStruct::const_iterator it = streams.begin(); it != streams.end(); ++it)
    {
        XmlRpc::XmlRpcValue stream = streams[it->first];
        mountpoint = static_cast<std::string>(stream["mountpoint"]);

        // Check which stream the client has disconnected from
        if (url==mountpoint) {
            if (num_of_clients[url] > 0) num_of_clients[url]--;
            if (num_of_clients[url] == 0) {
                // No-one else is connected. Stop the subscription.
                subs[url].shutdown();
                appsrc[url] = NULL;
            }
        }
    }
}

void Image2RTSPNodelet::print_info(char *s) {
    NODELET_INFO("%s",s);
}

void Image2RTSPNodelet::print_error(char *s) {
    NODELET_ERROR("%s",s);
}

PLUGINLIB_EXPORT_CLASS(image2rtsp::Image2RTSPNodelet, nodelet::Nodelet)
