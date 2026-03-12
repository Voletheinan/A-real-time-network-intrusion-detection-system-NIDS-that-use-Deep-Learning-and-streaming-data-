// [GET] /admin/dashboard
module.exports.index = async (req, res) => {
    res.render('admin/pages/dashboard', {
        title: 'NIDS Dashboard',
        currentRoute: 'dashboard'
    });
};
