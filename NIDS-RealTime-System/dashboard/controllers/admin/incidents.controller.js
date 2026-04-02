// [GET] /admin/incidents
module.exports.index = async (req, res) => {
    res.render('admin/pages/incidents', {
        title: 'Security Incidents',
        currentRoute: 'incidents'
    });
};
