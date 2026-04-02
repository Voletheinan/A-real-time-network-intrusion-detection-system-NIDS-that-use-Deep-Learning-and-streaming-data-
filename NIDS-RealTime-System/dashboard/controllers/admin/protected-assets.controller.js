// [GET] /admin/protected-assets
module.exports.index = async (req, res) => {
    res.render('admin/pages/protected-assets', {
        title: 'Protected Assets',
        currentRoute: 'protected-assets'
    });
};
